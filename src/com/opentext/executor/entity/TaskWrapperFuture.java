package com.opentext.executor.entity;

import java.util.concurrent.FutureTask;

/***
 * Task wrapper is extension of {@link FutureTask} which stores task object needed to acquire lock before execution, and
 * it prevents concurrent execution of task if belongs to same group.
 * @param <V>
 */
public class TaskWrapperFuture<V> extends FutureTask<V> {
    private final Task task;

    public TaskWrapperFuture(Task task){
        super(task.taskAction());
        this.task = task;
    }
    public Task getTask(){
        return task;
    }
}
