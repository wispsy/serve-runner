"""Qualify optional Function Sequence composition without base dependencies."""

import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
import subprocess
import tempfile

from function_sequence import NativeResolver, Pipeline, Ref, Step
from function_sequence.application import execute
from serve_runner import FunctionSequenceHandler, JobState, SQLiteJobQueue, execute_job


async def exercise():
    with tempfile.TemporaryDirectory(prefix="runner-workflow-", dir="/tmp") as temporary:
        directory = Path(temporary)
        calls = []
        def first(value):
            calls.append("first")
            return value.upper()
        def second(value):
            calls.append("second")
            return value + "!"
        workflow = Pipeline("queued", version="1", steps=(Step("a", "first", {"value": "hello"}),
                            Step("b", "second", {"value": Ref("a")})), outputs={"value": Ref("b")})
        resolver = NativeResolver({"first": first, "second": second})
        with SQLiteJobQueue(directory / "jobs.db") as queue:
            job = queue.submit("workflow", b"trusted-definition-key", retry_delay=0)
            def prepare(context):
                checkpoint = directory / (context.job.id + ".json")
                context.checkpoint(b"caller-owned-function-sequence-progress")
                return dict(workflow=workflow, resolver=resolver, resolver_version="1", inputs={},
                            checkpoint=checkpoint, resume=checkpoint.exists(),
                            pace="function" if context.job.attempts == 1 else "auto")
            handler = FunctionSequenceHandler(execute, prepare=prepare, encode=lambda outcome: json.dumps(outcome["outputs"]).encode())
            paused = await execute_job(queue, queue.claim("worker"), handler)
            assert paused.state == JobState.QUEUED and calls == ["first"]
            resumed = await execute_job(queue, queue.claim("worker"), handler)
            assert resumed.state == JobState.SUCCEEDED and calls == ["first", "second"]
            assert json.loads(resumed.result) == {"value": "HELLO!"}

            # Queue retries do not silently retry an uncertain workflow action.
            uncertain_calls = []
            def effect():
                uncertain_calls.append("effect")
                if len(uncertain_calls) == 1:
                    raise RuntimeError("fixture uncertain effect")
                return "done"
            uncertain = Pipeline("uncertain", version="1", steps=(Step("effect", "effect", {}),), outputs={"value": Ref("effect")})
            uncertain_resolver = NativeResolver({"effect": effect})
            explicit_retry = False
            def prepare_uncertain(context):
                checkpoint = directory / (context.job.id + ".json")
                return dict(workflow=uncertain, resolver=uncertain_resolver, resolver_version="1", inputs={},
                            checkpoint=checkpoint, resume=checkpoint.exists(), retry=explicit_retry)
            uncertain_handler = FunctionSequenceHandler(execute, prepare=prepare_uncertain, encode=lambda outcome: json.dumps(outcome["outputs"]).encode())
            queue.submit("workflow", b"uncertain-definition", retry_delay=0)
            first_attempt = await execute_job(queue, queue.claim("worker"), uncertain_handler)
            refused = await execute_job(queue, queue.claim("worker"), uncertain_handler)
            assert first_attempt.state == refused.state == JobState.QUEUED and len(uncertain_calls) == 1
            explicit_retry = True  # An application/operator decision, never inferred by the queue.
            recovered = await execute_job(queue, queue.claim("worker"), uncertain_handler)
            assert recovered.state == JobState.SUCCEEDED and len(uncertain_calls) == 2
            return {"paused_resume": "completed prefix preserved", "uncertain_retry": "refused until explicit opt-in",
                    "attempts": [resumed.attempts, recovered.attempts], "job": job.id}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("reports/jobs.json"))
    args = parser.parse_args()
    report = {"passed": False, "function_sequence": version("function-sequence"),
              "source": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}
    try:
        report["composition"] = asyncio.run(exercise())
        report["passed"] = True
    except BaseException as exc:
        report["failure"] = type(exc).__name__
        raise
    finally:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
