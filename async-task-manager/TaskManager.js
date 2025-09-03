class TaskManager {
  constructor(maxConcurrentTasks = 2) {
    this.maxConcurrentTasks = maxConcurrentTasks;
    this.tasks = new Map();
    this.runningTasks = 0;
    this.nextTaskId = 1;
    this._executionPromise = null;
    this._resolveExecution = null;
  }

  addTask(taskFunction, priority = 1, dependencies = [], timeout) {
    const taskId = `task${this.nextTaskId++}`;
    const task = {
      id: taskId,
      taskFunction: taskFunction,
      priority,
      dependencies: new Set(dependencies),
      dependents: new Set(),
      status: "pending",
      timeout,
      timeoutId: null,
    };

    for (const depId of dependencies) {
      if (!this.tasks.has(depId)) {
        throw new Error(
          `Зависимость '${depId}' для задачи '${taskId}' не найдена.`
        );
      }
      this.tasks.get(depId).dependents.add(taskId);
    }

    this.tasks.set(taskId, task);

    if (this.runningTasks > 0 || this._executionPromise) {
      this._tryExecuteNext();
    }

    return taskId;
  }

  executeTasks() {
    if (!this._executionPromise) {
      this._executionPromise = new Promise((resolve) => {
        this._resolveExecution = resolve;
      });
    }

    this._tryExecuteNext();
    return this._executionPromise;
  }

  cancelTask(taskId) {
    const task = this.tasks.get(taskId);
    if (!task) {
      return;
    }

    const cancelRecursively = (currentTaskId) => {
      const currentTask = this.tasks.get(currentTaskId);
      if (
        !currentTask ||
        ["completed", "failed", "cancelled"].includes(currentTask.status)
      ) {
        return;
      }

      if (currentTask.timeoutId) {
        clearTimeout(currentTask.timeoutId);
        currentTask.timeoutId = null;
      }

      const oldStatus = currentTask.status;
      currentTask.status = "cancelled";

      if (oldStatus === "running") {
        this.runningTasks--;
      }

      currentTask.dependents.forEach((dependentId) =>
        cancelRecursively(dependentId)
      );
    };

    cancelRecursively(taskId);
    this._tryExecuteNext();
    this._checkCompletion();
  }

  changePriority(taskId, newPriority) {
    const task = this.tasks.get(taskId);
    if (!task) {
      return;
    }
    if (task.status === "pending") {
      task.priority = newPriority;
    }
  }

  getStatus() {
    const statuses = {};
    for (const [taskId, task] of this.tasks.entries()) {
      statuses[taskId] = task.status;
    }
    return statuses;
  }

  _tryExecuteNext() {
    while (this.runningTasks < this.maxConcurrentTasks) {
      const taskToRun = this._findNextTask();
      if (!taskToRun) {
        break;
      }
      this._executeTask(taskToRun);
    }
    this._checkCompletion();
  }

  _findNextTask() {
    let bestTask = null;
    let highestPriority = -Infinity;

    for (const task of this.tasks.values()) {
      if (task.status === "pending") {
        const dependenciesMet = [...task.dependencies].every((depId) => {
          const depTask = this.tasks.get(depId);
          return depTask && depTask.status === "completed";
        });

        if (dependenciesMet && task.priority > highestPriority) {
          highestPriority = task.priority;
          bestTask = task;
        }
      }
    }
    return bestTask;
  }

  async _executeTask(task) {
    if (task.status !== "pending") return;

    task.status = "running";
    this.runningTasks++;

    if (task.timeout) {
      task.timeoutId = setTimeout(() => {
        if (task.status === "running") {
          this._updateTaskStatus(task, "failed");
          task.dependents.forEach((depId) => this.cancelTask(depId));
        }
      }, task.timeout);
    }

    try {
      await task.taskFunction();
      if (task.status === "running") {
        this._updateTaskStatus(task, "completed");
      }
    } catch (error) {
      if (task.status === "running") {
        this._updateTaskStatus(task, "failed");
        task.dependents.forEach((depId) => this.cancelTask(depId));
      }
    }
  }

  _updateTaskStatus(task, newStatus) {
    if (task.timeoutId) {
      clearTimeout(task.timeoutId);
      task.timeoutId = null;
    }
    task.status = newStatus;
    this.runningTasks--;
    this._tryExecuteNext();
  }

  _checkCompletion() {
    if (this.runningTasks > 0) return;

    const allDone = [...this.tasks.values()].every((task) =>
      ["completed", "failed", "cancelled"].includes(task.status)
    );

    if (allDone && this._resolveExecution) {
      this._resolveExecution();
      this._executionPromise = null;
      this._resolveExecution = null;
    }
  }
}
