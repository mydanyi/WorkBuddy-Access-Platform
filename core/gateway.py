"""Local OpenAI-compatible HTTP gateway in front of the chat backend.

Public endpoints (all local, no upstream account data ever leaks):

* ``POST /v1/chat/completions`` -- bearer-authenticated; streams SSE or returns an
  aggregated JSON completion, exactly as the client asked;
* ``GET /v1/models`` -- bearer-authenticated; the model list this install can
  actually serve, read from the local CLI (never from an upstream account API);
* ``GET /health`` / ``GET /healthz`` -- unauthenticated; a bare status, no
  account data.

Behaviour pinned by the contract tests:

* with an empty ``api_key`` the chat listener is never opened;
* admission is counted precisely against ``concurrency + queue_size``, a full
  queue or an expired queue wait answers 429 with ``Retry-After``, and the RPM
  budget is judged before enqueueing but spent per *real* ACP prompt;
* the virtual ordered model (``core.routing.ORDERED_MODEL_ID``) is always
  advertised, but only *served* while the route is enabled -- a disabled route
  answers a fixed local 400 instead of vanishing from the list; its candidates
  are walked by the real :class:`core.routing.ModelRouter`, and the virtual
  Chinese id is never forwarded to a CLI process;
* credit multipliers are display-only: a priced model is listed as
  ``<id> [0.79x]`` (or ``<id> [0.395x · 错峰使用]`` under an active promotion)
  and the suffix is stripped again before the id reaches the CLI; an unpriced
  model stays a bare id, and a failed price read only costs the suffix;
* a model id that the local catalog does not contain is a fixed local 400 (never
  a spawned process that would fail later with a 502); when the catalog is empty
  -- nothing has ever been read -- or is only the ``models.json`` subset (the
  ``--help`` read never succeeded), the check is skipped rather than refusing
  every request;
* the request body is capped by ``gateway.max_request_body_mb`` (default 16
  MiB) in real UTF-8 bytes -- Content-Length and chunked bodies alike -- with an
  OpenAI-compatible JSON ``413 request_too_large`` that echoes no request data;
* the streamed response is prepared only once the first valid frame exists, so a
  pre-stream failure still yields a real HTTP error; a mid-stream failure emits
  an OpenAI ``error`` event and never a fabricated ``[DONE]``;
* the upstream is never replayed automatically after the stream has started;
* a local :class:`core.limits.LimitExceeded` is always a 429, never a 502, and
  never turns into a standby attempt;
* ``stop`` cancels queued waiters and in-flight handlers, then cleans the runner.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import math

from aiohttp import web
from astrbot.api import logger

from .chat import aggregate_chunks
from .credits import display_model_id
from .errors import ChatStreamError, UpstreamError
from .limits import ConcurrencyGate, LimitExceeded
from .models import MAX_MODEL_ID_CHARS, strip_model_alias
from .routing import ORDERED_MODEL_ID

COMPLETIONS_PATH = "/v1/chat/completions"
MODELS_PATH = "/v1/models"
HEALTH_PATH = "/health"
HEALTHZ_PATH = "/healthz"

_MIB = 1024 * 1024
# Approved default body cap; ``0`` never means "unlimited".
_DEFAULT_MAX_REQUEST_BODY_MB = 16

# 倍率是两次串行的上游请求。它只影响显示，却挂在 ``/v1/models`` 的应答路径上：
# 计费接口一卡，客户端会先于网关超时，连一行模型 ID 都拿不到。所以只给它这点
# 时间，到点就交裸 ID；到点即取消，顺带让 ``ModelPricing`` 记一笔退避。
PRICING_WAIT_SECONDS = 5.0

# The router's own fixed code for "no candidate may be asked this round": that
# refusal is a *local* 429 rate limit, never a plain upstream failure.
_ROUTING_COOLING_CODE = "routing_cooling"

_SSE_HEADERS = {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
}


async def _aclose(agen) -> None:
    with contextlib.suppress(Exception):
        await agen.aclose()


def _with_candidate_model(chunk, model):
    """Fill a missing ``model`` on a routed frame with its known candidate id.

    A frame that already carries a usable ``model`` (and every non-dict frame) is
    returned untouched, so the upstream's own metadata always wins.
    """
    if not isinstance(chunk, dict):
        return chunk
    if not isinstance(model, str) or not model:
        return chunk
    if chunk.get("model") not in (None, ""):
        return chunk
    tagged = dict(chunk)
    tagged["model"] = model
    return tagged


class Gateway:
    """Hosts the OpenAI-compatible endpoints and owns the shared gate."""

    def __init__(
        self,
        chat,
        *,
        api_key,
        host="127.0.0.1",
        port=0,
        concurrency=1,
        rpm=6,
        queue_size=2,
        queue_timeout=30.0,
        limits=None,
        router=None,
        catalog=None,
        pricing=None,
        max_request_body_mb=_DEFAULT_MAX_REQUEST_BODY_MB,
    ):
        # The body cap is a positive integer number of MiB: ``bool``, ``0``, a
        # negative value, a float or a string is a programming error, never a
        # silent "unlimited".
        if (
            isinstance(max_request_body_mb, bool)
            or not isinstance(max_request_body_mb, int)
            or max_request_body_mb <= 0
        ):
            raise ValueError("max_request_body_mb must be a positive integer")
        self._chat = chat
        # 模型清单的来源。给 ``None`` 表示"这个网关不掌握清单"：``/v1/models``
        # 就只报虚拟入口，聊天也不做未知模型校验。生产里一定是
        # :class:`core.models.ModelCatalog`。
        self._catalog = catalog
        # 倍率表（:class:`core.pricing.ModelPricing`）。给 ``None`` 就是"不显示
        # 积分"，模型名回到裸 ID——这条链路只影响显示，缺了它一切照旧。
        self._pricing = pricing
        self._router = router
        self._api_key = api_key or ""
        self._host = host
        self._port = port
        self._max_request_body_mb = max_request_body_mb
        self._max_request_body_bytes = max_request_body_mb * _MIB
        # 并发门挂在**聊天后端**上，而不是网关自己：直连后端和走网关用的是同一个
        # 预算。网关把自己配置的那份写上去（默认 1 并发、6 RPM、队列 2、等 30 秒）。
        if limits is not None:
            chat.limits = limits
        else:
            chat.limits = ConcurrencyGate(
                concurrency=concurrency,
                queue_size=queue_size,
                queue_timeout=queue_timeout,
                rpm=rpm,
            )
        self.limits = chat.limits
        self._runner = None
        self._site = None
        self.bound_port = None
        self._inflight = set()
        self._stopping = False
        # aiohttp raises once the *streamed* body reaches ``client_max_size``, so
        # one byte of slack keeps a body of exactly the approved size acceptable
        # and refuses only a genuinely larger one; the handler's own checks stay
        # byte-exact against ``max_request_body_bytes``.
        self._app = web.Application(
            middlewares=[self._track_inflight],
            client_max_size=self._max_request_body_bytes + 1,
        )
        self._app.router.add_post(COMPLETIONS_PATH, self._handle_chat)
        self._app.router.add_get(MODELS_PATH, self._handle_models)
        self._app.router.add_get(HEALTH_PATH, self._handle_health)
        self._app.router.add_get(HEALTHZ_PATH, self._handle_health)

    # -- lifecycle -----------------------------------------------------------

    @web.middleware
    async def _track_inflight(self, request, handler):
        task = asyncio.current_task()
        if task is not None:
            self._inflight.add(task)
        try:
            return await handler(request)
        finally:
            if task is not None:
                self._inflight.discard(task)

    async def start(self) -> None:
        """Bind the listener unless no API key is configured (then never listen)."""
        if not self._api_key:
            self.bound_port = None
            return
        if self._stopping:
            # 已经有人喊过停了。这时候再绑，那条监听就再也没人关得掉：拆卸那边
            # 早把引用丢干净了（收尾已经把 ``self.gateway`` 置空）。
            self.bound_port = None
            return
        # ``handler_cancellation`` is an ``AppRunner`` argument, not an
        # ``Application`` one: it lets a client disconnect cancel the handler.
        runner = web.AppRunner(self._app, handler_cancellation=True)
        self._runner = runner
        await runner.setup()
        site = web.TCPSite(runner, self._host, self._port)
        self._site = site
        await site.start()
        if self._stopping:
            # 停在这几跳的中间：``stop()`` 那时看到的 ``site`` 还没起来，aiohttp 的
            # ``cleanup()`` 对"还没 start 的 site"只是把它从注册表里摘掉，不会关随后
            # 才建好的那条监听。这里自己收——端口要是留着，下一次重载会绑不上。
            with contextlib.suppress(Exception):
                await site.stop()
            with contextlib.suppress(Exception):
                await runner.cleanup()
            if self._runner is runner:
                self._runner = None
                self._site = None
            self.bound_port = None
            return
        address = runner.addresses[0]
        self.bound_port = int(address[1])

    async def stop(self) -> None:
        """Refuse new work, cancel + await in-flight handlers, clean the runner."""
        self._stopping = True
        await self.limits.close()
        current = asyncio.current_task()
        tasks = [t for t in list(self._inflight) if t is not current]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._runner is not None:
            with contextlib.suppress(Exception):
                await self._runner.cleanup()
            self._runner = None
            self._site = None
        # No bound port means "no longer listening".
        self.bound_port = None

    # -- auth / responses ----------------------------------------------------

    def _authorized(self, request) -> bool:
        if not self._api_key:
            return False
        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            return False
        # Compare as UTF-8 bytes: a wrong non-ASCII bearer (e.g. a Latin-1 'é')
        # must be a clean 401, never a 500 from ``compare_digest`` on non-ASCII
        # ``str`` inputs.
        return hmac.compare_digest(
            token.encode("utf-8"), self._api_key.encode("utf-8")
        )

    def _json_error(self, status, message, err_type, retry_after=None, *, code=None):
        """The one JSON error shape; ``retry_after`` stays the 4th positional.

        ``code`` is keyword-only so every existing call site keeps its meaning;
        only a 413 sets it, everything else keeps the historic ``null``.
        """
        response = web.json_response(
            {"error": {"message": message, "type": err_type, "code": code}},
            status=status,
        )
        if retry_after:
            response.headers["Retry-After"] = str(
                max(1, int(math.ceil(float(retry_after))))
            )
        return response

    def _auth_error(self):
        return self._json_error(401, "invalid or missing API key", "invalid_request_error")

    def _limited_error(self, exc):
        return self._json_error(
            429,
            "rate limit exceeded: " + exc.reason,
            "rate_limit_error",
            exc.retry_after,
        )

    def _too_large_error(self):
        """The fixed JSON 413: states the limit and the knob, echoes no body."""
        return self._json_error(
            413,
            "请求体超过上限 {} MiB（gateway.max_request_body_mb）；"
            "请缩减历史消息、工具定义或图片内容，或调整该配置后重试。".format(
                self._max_request_body_mb
            ),
            "request_too_large",
            code="request_too_large",
        )

    def _frame_too_large_error(self):
        """The 413 for a prompt that fits the body cap but not one ACP frame.

        Same fixed shape and type as :meth:`_too_large_error`, different cause:
        the body was under ``max_request_body_mb``, the content itself is what
        overflowed. Pointing at that setting would send the caller to turn a
        knob that cannot help, so the text only says what to cut.
        """
        return self._json_error(
            413,
            "请求内容超过单次请求的内容上限；请缩减历史消息或单条消息的内容后重试。",
            "request_too_large",
            code="request_too_large",
        )

    def _failed_error(self, exc):
        if isinstance(exc, UpstreamError):
            status = exc.status if isinstance(exc.status, int) and exc.status >= 400 else 502
        else:
            status = getattr(exc, "status", 502) or 502
        if status == 413:
            # 这条提示词自己太大（正文 + 历史 + 附件超过一帧的上限），不是上游出事。
            # 回一句能照着改的话；"upstream request failed" 只会让人去查网络。
            return self._frame_too_large_error()
        # Only the router's own 429 cooling refusal reads as a rate limit (HTTP
        # 429 and its Retry-After are kept); every other upstream failure keeps
        # the historic ``upstream_error`` type and is never a local limit.
        err_type = "upstream_error"
        if (
            isinstance(exc, UpstreamError)
            and status == 429
            and getattr(exc, "code", None) == _ROUTING_COOLING_CODE
        ):
            err_type = "rate_limit_error"
        return self._json_error(
            status,
            "upstream request failed",
            err_type,
            getattr(exc, "retry_after", None),
        )

    # -- routing helpers -----------------------------------------------------

    def _route_enabled(self) -> bool:
        """True only for a real router whose enabled route is configured."""
        router = self._router
        if router is None:
            return False
        try:
            status = router.status()
        except Exception:
            return False
        return isinstance(status, dict) and status.get("enabled") is True

    async def _candidate_stream(self, payload):
        """One routed attempt: the real chat stream, muted for the observer.

        The router hands back only a shallow copy with a real candidate ``model``,
        so the payload itself is forwarded untouched and exactly one admission
        slot (already held by the caller) is used -- a standby attempt never
        takes a second one.
        """
        model = payload.get("model") if isinstance(payload, dict) else None
        agen = self._chat.stream(payload, observe_errors=False)
        try:
            async for chunk in agen:
                yield _with_candidate_model(chunk, model)
        finally:
            await _aclose(agen)

    def _declared_too_large(self, request) -> bool:
        """The declared Content-Length is over the cap (no body byte read yet)."""
        length = request.content_length
        return (
            isinstance(length, int)
            and not isinstance(length, bool)
            and length > self._max_request_body_bytes
        )

    # -- handlers ------------------------------------------------------------

    async def _handle_health(self, request):
        return web.json_response({"status": "ok"})

    async def _catalog_models(self) -> list:
        """取本地模型清单；读不到就当空列表，绝不编一份出来。

        ``ensure`` 自带保鲜期，所以这里不会每来一次请求就 spawn 一个 ``--help``。
        读失败是"这台机器上没装 CLI / 还没读过"，只影响本接口与未知模型校验，不该
        让 ``/v1/models`` 变成一个 5xx。
        """
        catalog = self._catalog
        if catalog is None:
            return []
        try:
            models = await catalog.ensure()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - 清单读不出来不是网关故障
            return []
        if not isinstance(models, list):
            return []
        return [model for model in models if isinstance(model, str) and model]

    def _known_model(self, model, models) -> bool:
        """该模型能不能交给 CLI。

        清单为空时一律放行：那说明这台机器还没成功读过清单（CLI 没装、装晚了一步），
        此时拒绝所有请求只会把"还没准备好"变成"永远不能用"。清单非空才做校验——
        此时一个不认识的 id 意味着 CLI 那边一定会失败，早点回 400 比让它变成一条
        注定失败的进程 + 一条"上游异常"提醒好。

        但清单得**够格**当允许列表：``models.json`` 那条回退只含运维手写的
        ``custom-local:``，是个子集。拿子集拦人，内置模型会全部 400——那正是本次要
        修的那个 bug，只不过发生在"``--help`` 从一开始就没读成"这条路径上。不够格就
        降级为 advisory：放行给下游，让 CLI 报真实错误。
        """
        if not models:
            return True
        if not self._catalog_is_authoritative():
            return True
        return model in models

    def _catalog_is_authoritative(self) -> bool:
        """清单能否当允许列表用；见 :attr:`core.models.ModelCatalog.authoritative`。

        拿不准就当"不够格"：漏拦一个模型只是让下游报真实错误，拦错一个却会把本来能
        用的请求变成 400，而用户从错误文本里看不出是清单的锅。
        """
        catalog = self._catalog
        return bool(getattr(catalog, "authoritative", False))

    async def _pricing_details(self) -> dict:
        """倍率表；读不到就当空表。

        与 :meth:`_catalog_models` 同一个道理：这是显示层的数据，缺了只会让模型名
        退回裸 ID，绝不该让 ``/v1/models`` 变成 5xx。也绝不该让客户端干等——倍率
        要串行读两个接口，计费一慢，默认的 HTTP 超时比客户端自己的耐心长得多。
        所以这里给一个短上限，到点交裸 ID，重读留给下一次。
        """
        pricing = self._pricing
        if pricing is None:
            return {}
        try:
            details = await asyncio.wait_for(
                pricing.ensure(), timeout=PRICING_WAIT_SECONDS
            )
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - 没有倍率不是网关故障
            return {}
        return details if isinstance(details, dict) else {}

    async def _handle_models(self, request):
        if not self._authorized(request):
            return self._auth_error()
        models = await self._catalog_models()
        details = await self._pricing_details()
        data = []
        for model in models:
            detail = details.get(model)
            if isinstance(detail, dict):
                # 有价才拼后缀：``glm-5.2 [0.79x]``。这是 AstrBot 唯一能显示价格
                # 的位置，请求回来时再按同一形状剥掉（见 ``_handle_chat``）。
                entry = {"id": display_model_id(detail)}
            else:
                entry = {"id": model}
            entry.update(
                {"object": "model", "created": 0, "owned_by": "workbuddy"}
            )
            if isinstance(detail, dict):
                entry["credits"] = detail.get("credits")
                entry["effective_credits"] = detail.get("effective_credits")
                entry["promo_label"] = detail.get("promo_label", "")
                entry["promo_note"] = detail.get("promo_note", "")
            data.append(entry)
        # 虚拟入口**始终**列出来。它能不能用由 ``routing.enabled`` 决定：关着的时候
        # 选了它会拿到一条明确的本地 400，而不是从列表里凭空消失——消失了没人看得
        # 出原因，只会以为功能被删了（真踩过）。
        data.append(
            {
                "id": ORDERED_MODEL_ID,
                "object": "model",
                "created": 0,
                "owned_by": "workbuddy",
            }
        )
        return web.json_response({"object": "list", "data": data})

    async def _handle_chat(self, request):
        # Authorization and the shutdown flag are judged before a single body
        # byte is read.
        if not self._authorized(request):
            return self._auth_error()
        if self._stopping:
            return self._json_error(503, "gateway is shutting down", "server_error")
        if self._declared_too_large(request):
            # Refused before admission and before the route: no slot, no upstream.
            return self._too_large_error()
        try:
            payload = await request.json()
        except web.HTTPRequestEntityTooLarge:
            # aiohttp raised on the real streamed byte count (chunked / multibyte
            # included): answer the same fixed JSON 413 instead of a bare page.
            return self._too_large_error()
        except Exception:
            return self._json_error(
                400, "request body must be valid JSON", "invalid_request_error"
            )
        if not isinstance(payload, dict):
            return self._json_error(
                400, "request body must be a JSON object", "invalid_request_error"
            )
        messages = payload.get("messages")
        if not payload.get("model") or not isinstance(messages, list) or not messages:
            return self._json_error(
                400,
                "both 'model' and a non-empty 'messages' list are required",
                "invalid_request_error",
            )
        # 模型名后面可能挂着显示用的倍率后缀（``glm-5.2 [0.79x]``，见
        # ``core.credits``）：那是我们自己在 ``/v1/models`` 里拼的，客户端会原样回传。
        # 按同一条规则剥掉再往下走——不剥的话，清单非空时它是一个本地 400，清单为空时
        # 又会带着后缀进 ``--model``。剥完往后每一层（路由判断、目录校验、下发）都只见
        # 纯 ID。
        payload = dict(payload)
        model = strip_model_alias(payload["model"])
        if not isinstance(model, str) or not model.strip():
            return self._json_error(
                400, "model must be a non-empty string", "invalid_request_error"
            )
        model = model.strip()
        if len(model) > MAX_MODEL_ID_CHARS:
            # 上限与"清单里能出现什么"是同一个常量（:data:`core.models.MAX_MODEL_ID_CHARS`）：
            # 清单是这道检查的广告，两边一旦分叉，就会出现"列出来的模型选不了"。
            # 固定文案，**不回声**：这个值来自请求体，可以有几 MB，原样拼回去就把
            # 网关变成了放大器。而且这道检查在限流之前，回显等于免费放大。
            return self._json_error(
                400, "model id is too long", "invalid_request_error"
            )
        payload["model"] = model
        if model == ORDERED_MODEL_ID:
            if not self._route_enabled():
                # The virtual id only exists with an enabled route: a fixed local
                # 4xx and never a single CLI process.
                return self._json_error(
                    400,
                    "the '{}' model requires an enabled routing list".format(
                        ORDERED_MODEL_ID
                    ),
                    "invalid_request_error",
                )
        elif not self._known_model(model, await self._catalog_models()):
            return self._json_error(
                400,
                "unknown model '{}': check /v1/models for the ids this install "
                "can serve".format(model),
                "invalid_request_error",
            )
        stream = bool(payload.get("stream"))
        try:
            # The rpm permit is only *judged* here; the chat layer spends it per
            # real upstream POST, so a failover never needs a second slot.
            async with self.limits.slot(count_rpm=False):
                return await self._serve(payload, stream, request)
        except LimitExceeded as exc:
            return self._limited_error(exc)

    async def _serve(self, payload, stream, request):
        if payload.get("model") == ORDERED_MODEL_ID:
            # The virtual id is walked by the real router; ``send`` opens exactly
            # one candidate stream inside the slot we already hold.
            agen = self._router.stream(payload, self._candidate_stream)
        else:
            agen = self._chat.stream(payload)
        if not stream:
            chunks = []
            try:
                async for chunk in agen:
                    chunks.append(chunk)
                return web.json_response(aggregate_chunks(chunks, payload))
            except LimitExceeded:
                # A local admission refusal is the caller's 429, never a 502 and
                # never a reason to try a standby model.
                raise
            except (UpstreamError, ChatStreamError) as exc:
                return self._failed_error(exc)
            except Exception:
                # 未预料的异常到调用方只剩一句固定的 502，不打日志根因就彻底消失了。
                # 真实踩过：Path 混进 JSON 报 TypeError，外面看到的就是没头没尾的
                # "upstream request failed"。异常原文只进日志，绝不进响应。
                logger.warning("gateway: unexpected chat failure", exc_info=True)
                return self._failed_error(ChatStreamError("upstream chat request failed"))
            finally:
                await _aclose(agen)

        # Fetch the first frame before preparing: a pre-stream failure can still
        # answer with a real HTTP status instead of a half-written SSE body.
        try:
            first = await agen.__anext__()
        except StopAsyncIteration:
            await _aclose(agen)
            return self._failed_error(ChatStreamError("upstream returned an empty stream"))
        except LimitExceeded:
            await _aclose(agen)
            raise
        except (UpstreamError, ChatStreamError) as exc:
            await _aclose(agen)
            return self._failed_error(exc)
        except Exception:
            await _aclose(agen)
            # 同上：首帧之前的未预知失败也要留下根因，不能再是无声的 502。
            logger.warning(
                "gateway: unexpected chat failure before the first frame", exc_info=True
            )
            return self._failed_error(ChatStreamError("upstream chat request failed"))
        except BaseException:
            await _aclose(agen)
            raise

        response = web.StreamResponse(status=200, headers=dict(_SSE_HEADERS))
        completed = False
        # ``prepare`` and every write live inside the try/finally so a client
        # disconnect or a failed ``prepare`` still closes the upstream generator.
        try:
            await response.prepare(request)
            await self._write_frame(response, first)
            async for chunk in agen:
                await self._write_frame(response, chunk)
            completed = True
        except (UpstreamError, ChatStreamError) as exc:
            # Mid-stream failure: an OpenAI error event, never a fake [DONE].
            with contextlib.suppress(Exception):
                await self._write_error_event(response, exc)
        finally:
            await _aclose(agen)
            if completed:
                with contextlib.suppress(Exception):
                    await response.write(b"data: [DONE]\n\n")
                with contextlib.suppress(Exception):
                    await response.write_eof()
        return response

    # -- frame writers -------------------------------------------------------

    async def _write_frame(self, response, chunk) -> None:
        data = json.dumps(chunk, ensure_ascii=False, separators=(",", ":"))
        await response.write(("data: " + data + "\n\n").encode("utf-8"))

    async def _write_error_event(self, response, exc) -> None:
        payload = {
            "error": {
                "message": str(exc),
                "type": "upstream_error",
                "code": getattr(exc, "code", None),
            }
        }
        data = json.dumps(payload, ensure_ascii=False)
        await response.write(("data: " + data + "\n\n").encode("utf-8"))
