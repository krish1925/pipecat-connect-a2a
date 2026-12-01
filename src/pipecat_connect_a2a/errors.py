"""Turn Pipecat pipeline errors into the A2A failure Connect understands."""

from typing import Any

from loguru import logger

from connect_a2a.constants import ErrorCategory
from pipecat_connect_a2a.serializer import AmazonConnectA2AFrameSerializer


def report_fatal_errors(worker: Any, serializer: AmazonConnectA2AFrameSerializer) -> None:
    """Send TASK_STATE_FAILED to Connect when the pipeline hits an error it can't recover from.

    "Can't recover" means a fatal ``ErrorFrame`` or a processor Pipecat marked
    unusable (e.g. rejected STT/LLM/TTS credentials). Connect then routes the
    contact down the flow's Error branch instead of leaving the caller in silence.
    Pair it with ``PipelineWorker(processor_unusable_policy=END)`` (or CANCEL) so
    the pipeline stops after the failure is reported.
    """

    async def _on_error(_worker: Any, frame: Any) -> None:
        processor = getattr(frame, "processor", None)
        unusable = processor is not None and not getattr(processor, "is_usable", True)
        if not (getattr(frame, "fatal", False) or unusable):
            return
        name = type(processor).__name__ if processor is not None else "pipeline"
        logger.error(f"a2a: fatal error in {name}: {frame.error}")
        await serializer.fail(
            f"{name}: {frame.error}", code=424, category=ErrorCategory.DEPENDENCY_FAILURE
        )

    worker.add_event_handler("on_pipeline_error", _on_error)
