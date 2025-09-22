package com.opentext.executor.defination;

import com.opentext.executor.entity.Task;

import java.util.concurrent.Future;

public interface TaskExecutor {
    /**
      * Submit new task to be queued and executed.
      *
      * @param task Task to be executed by the executor. Must not be null.
      * @return Future for the task asynchronous computation result.

      */
    Future submitTask(Task task);

    /**
     * added new method to shut down task executor
     */
    void shutDown();
}
