
# Autonomous System

```python
#!/usr/bin/env python3
"""
Autonomous task execution system with decision-making capabilities.
Designed for adaptive workflow management and self-optimization.
"""

import asyncio
import logging
from datetime import datetime
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Optional
import json

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRY = "retry"


@dataclass
class Task:
    id: str
    name: str
    handler: Callable
    priority: int = 0
    max_retries: int = 3
    timeout: int = 30
    status: TaskStatus = TaskStatus.PENDING
    retries: int = 0
    result: Optional[Any] = None
    error: Optional[str] = None


class AutonomousExecutor:
    """Manages autonomous task execution with adaptive scheduling."""

    def __init__(self, max_concurrent: int = 5):
        self.tasks: Dict[str, Task] = {}
        self.max_concurrent = max_concurrent
        self.running_tasks: set = set()
        self.completed_count = 0
        self.failed_count = 0

    def register_task(
        self,
        task_id: str,
        name: str,
        handler: Callable,
        priority: int = 0,
        max_retries: int = 3,
        timeout: int = 30,
    ) -> Task:
        """Register a new task for autonomous execution."""
        task = Task(
            id=task_id,
            name=name,
            handler=handler,
            priority=priority,
            max_retries=max_retries,
            timeout=timeout,
        )
        self.tasks[task_id] = task
        logger.info(f"Task registered: {name} (ID: {task_id})")
        return task

    def get_next_tasks(self) -> List[Task]:
        """Select next tasks based on priority and status."""
        available = [
            t for t in self.tasks.values()
            if t.status in (TaskStatus.PENDING, TaskStatus.RETRY)
            and t.id not in self.running_tasks
        ]
        available.sort(key=lambda t: (-t.priority, t.id))
        return available[: self.max_concurrent - len(self.running_tasks)]

    async def execute_task(self, task: Task) -> None:
        """Execute a single task with error handling."""
        task.status = TaskStatus.RUNNING
        self.running_tasks.add(task.id)
        logger.info(f"Executing: {task.name}")

        try:
            task.result = await asyncio.wait_for(
                self._run_handler(task.handler),
                timeout=task.timeout
            )
            task.status = TaskStatus.COMPLETED
            self.completed_count += 1
            logger.info(f"Completed: {task.name}")

        except asyncio.TimeoutError:
            task.error = "Task timeout"
            self._handle_failure(task)

        except Exception as e:
            task.error = str(e)
            self._handle_failure(task)

        finally:
            self.running_tasks.discard(task.id)

    async def _run_handler(self, handler: Callable) -> Any:
        """Execute handler with async support."""
        if asyncio.iscoroutinefunction(handler):
            return await handler()
        else:
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(None, handler)

    def _handle_failure(self, task: Task) -> None:
        """Handle task failure with retry logic."""
        if task.retries < task.max_retries:
            task.retries += 1
            task.status = TaskStatus.RETRY
            logger.warning(
                f"Retrying {task.name} ({task.retries}/{task.max_retries})"
            )
        else:
            task.status = TaskStatus.FAILED
            self.failed_count += 1
            logger.error(f"Failed: {task.name} - {task.error}")

    async def run(self) -> None:
        """Main autonomous execution loop."""
        logger.info("Autonomous executor started")
        
        while self.tasks:
            next_tasks = self.get_next_tasks()
            
            if not next_tasks and not self.running_tasks:
                break

            if next_tasks:
                await asyncio.gather(
                    *[self.execute_task(t) for t in next_tasks]
                )

            await asyncio.sleep(0.5)

        self._print_summary()

    def _print_summary(self) -> None:
        """Print execution summary."""
        total = len(self.tasks)
        logger.info(
            f"Completed: {self.completed_count}/{total} | "
            f"Failed: {self.failed_count}/{total}"
        )

    def get_status(self) -> Dict[str, Any]:
        """Get current executor status."""
        return {
            "timestamp": datetime.now().isoformat(),
            "total_tasks": len(self.tasks),
            "running": len(self.running_tasks),
            "completed": self.completed_count,
            "failed": self.failed_count,
            "tasks": {
                t.id: {
                    "name": t.name,
                    "status": t.status.value,
                    "retries": t.retries,
                    "error": t.error,
                }
                for t in self.tasks.values()
            },
        }


# Example usage
async def sample_task_1():
    await asyncio.sleep(1)
    return "Task 1 completed"


async def sample_task_2():
    await asyncio.sleep(0.5)
    return "Task 2 completed"


def sample_task_3():
    return "Task 3 completed"


async def main():
    executor = AutonomousExecutor(max_concurrent=3)

    executor.register_task("task1", "Fetch Data", sample_task_1, priority=2)
    executor.register_task("task2", "Process Data", sample_task_2, priority=1)
    executor.register_task("task3", "Save Results", sample_task_3, priority=0)

    await executor.run()
    print(json.dumps(executor.get_status(), indent=2))


if __name__ == "__main__":
    asyncio.run(main())
```
