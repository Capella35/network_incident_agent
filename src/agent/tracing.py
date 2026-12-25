"""Optional OpenTelemetry traces of agent runs, for a local Phoenix (milestone 10, step 7a).

`start` turns tracing on only when `PHOENIX_COLLECTOR_ENDPOINT` and `PHOENIX_API_KEY` are both
set; otherwise every span here is a no-op and nothing is exported. When on:
- the OpenAI SDK's calls become LLM spans (OpenInference): the instructions, messages, tool specs
  and output the model already received or sent, and token counts;
- `run_span` and `tool_span` add a span per investigation and per tool call; a tool span holds
  the tool's name, its arguments and the content returned to the model, nothing else.
Rule 11: no span carries the LLM key, a header, an env value or a file path; the Phoenix key is
sent only as the exporter's own `authorization` header. Spans are exported in the background
with a short timeout: an unreachable Phoenix logs export errors and never fails or slows a run.
The Postgres call log (`agent_runs`, `agent_steps`) stays the record (Rule 10); Phoenix is a
viewer.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING

from openinference.semconv.trace import OpenInferenceSpanKindValues, SpanAttributes
from opentelemetry import trace

if TYPE_CHECKING:  # the SDK and exporter load only when tracing starts (the console never does)
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SpanExporter

log = logging.getLogger("agent.tracing")

ENDPOINT_ENV, KEY_ENV = "PHOENIX_COLLECTOR_ENDPOINT", "PHOENIX_API_KEY"
EXPORT_TIMEOUT_S = 5.0  # per export, in the background thread
SERVICE_NAME = "netops-agent"

_NOOP = trace.NoOpTracer()
_tracer: trace.Tracer = _NOOP
_provider: TracerProvider | None = None


def start(env: Mapping[str, str] | None = None, *, exporter: SpanExporter | None = None) -> bool:
    """Turn tracing on from `env` (default: the process environment); `exporter` replaces the
    OTLP one (tests). Returns whether tracing is on. Idempotent while on."""
    global _tracer, _provider
    if _provider is not None:
        return True
    env = os.environ if env is None else env
    endpoint, key = env.get(ENDPOINT_ENV, "").strip(), env.get(KEY_ENV, "").strip()
    if not endpoint:
        return False
    if not key:
        log.warning("%s is set but %s is empty: tracing stays off", ENDPOINT_ENV, KEY_ENV)
        return False
    from openinference.instrumentation.openai import OpenAIInstrumentor
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": SERVICE_NAME}))
    provider.add_span_processor(
        BatchSpanProcessor(
            exporter
            or OTLPSpanExporter(
                endpoint=endpoint,
                headers={"authorization": f"Bearer {key}"},
                timeout=EXPORT_TIMEOUT_S,
            ),
            export_timeout_millis=EXPORT_TIMEOUT_S * 1000,
        )
    )
    OpenAIInstrumentor().instrument(tracer_provider=provider)
    _provider, _tracer = provider, provider.get_tracer(__name__)
    log.info("tracing agent runs to Phoenix")  # never the endpoint or key
    return True


def stop() -> None:
    """Flush, then turn tracing off (tests; the process exit flushes on its own)."""
    global _tracer, _provider
    if _provider is None:
        return
    from openinference.instrumentation.openai import OpenAIInstrumentor

    OpenAIInstrumentor().uninstrument()
    _provider.shutdown()
    _provider, _tracer = None, _NOOP


def set_output(span: trace.Span, value: str) -> None:
    """What a span's step returned: a tool's content to the model, a run's status."""
    span.set_attribute(SpanAttributes.OUTPUT_VALUE, value)


@contextmanager
def run_span(run_id: str, incident_id: str, question: str) -> Iterator[trace.Span]:
    """The span of one investigation; the LLM and tool spans nest under it. `run_id` matches
    `agent_runs.run_id`."""
    with _tracer.start_as_current_span(
        "investigate",
        attributes={
            SpanAttributes.OPENINFERENCE_SPAN_KIND: OpenInferenceSpanKindValues.AGENT.value,
            SpanAttributes.INPUT_VALUE: question,
            "agent.run_id": run_id,
            "agent.incident_id": incident_id,
        },
    ) as span:
        yield span


@contextmanager
def tool_span(name: str, arguments: str) -> Iterator[trace.Span]:
    """The span of one tool call: `arguments` as the model wrote them; the caller sets the
    content returned to the model with `set_output`."""
    with _tracer.start_as_current_span(
        name,
        attributes={
            SpanAttributes.OPENINFERENCE_SPAN_KIND: OpenInferenceSpanKindValues.TOOL.value,
            SpanAttributes.TOOL_NAME: name,
            SpanAttributes.INPUT_VALUE: arguments,
        },
    ) as span:
        yield span
