package com.opentext.executor.defination.impl;

import com.opentext.executor.entity.Task;
import com.opentext.executor.entity.TaskWrapperFuture;
import com.opentext.executor.defination.TaskExecutor;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class TaskExecutorImpl implements TaskExecutor {
    private BlockingQueue<TaskWrapperFuture> tasks ;
    private List<Thread> threads = new ArrayList<>();
    private AtomicBoolean shouldShutDown = new AtomicBoolean(false);
    private Map<String,ReentrantLock> groupLockMap= new ConcurrentHashMap<>();
    private AtomicInteger idleThreads ;
    private int corePoolSize = 1000;
    private int MAX_WAIT_TIME_MILLIS ;

    /***
     * Constructor for maxWaitTimeInMillis
     * @param maxWaitTimeInMillis : Sets waiting time out for thread to wait for task.
     * @param corePoolSize : No of threads should be created at the time of creating object
     */
    public TaskExecutorImpl(int maxWaitTimeInMillis, int corePoolSize){
        this.MAX_WAIT_TIME_MILLIS = maxWaitTimeInMillis;
        new TaskExecutorImpl(corePoolSize);
    }

    /***
     * Create new Object with corePoolSize and default value of time out for thread to wait for task.
     * @param corePoolSize : No of threads should be created at the time of creating object
     */
    public TaskExecutorImpl(int corePoolSize){
        this.tasks =  new  LinkedBlockingDeque<>();
        this.idleThreads =  new AtomicInteger(corePoolSize);
        this.corePoolSize = corePoolSize;
        try {
            init(corePoolSize);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /****
     * Initialise the thread pool by creating pre created threads and waiting for task, once task is available in queue
     * they will be unblocked and acquire the lock on group task.
     *
     * It increments and decrements the count of idle threads to get track of any thread is occupied with task to prevent force
     * Shutdown .
     *
     *
     * @param corePoolSize
     * @throws InterruptedException
     */
    private void init(int corePoolSize) throws InterruptedException {
        while(corePoolSize > 0){
            Thread thread = new Thread(() -> {
                try {
                    while(!shouldShutDown.get()){
//                        System.out.println("Waiting for task....");
                        TaskWrapperFuture t = this.tasks.poll(MAX_WAIT_TIME_MILLIS, TimeUnit.MILLISECONDS);
                        if(t == null)
                            continue;
                        this.idleThreads.decrementAndGet();
                        executeTask(t);
                    }
                    System.out.println("Shutting down thread :: "+Thread.currentThread().getId());
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            threads.add(thread);
            thread.start();
            corePoolSize--;
        }
    }

    /***
     * Execute the task if multiple thread tries to execute tasks belongs to different taskgroup it will be able to execute else they will wait for lock
     * @param task
     */
    private void executeTask(TaskWrapperFuture task) {
        ReentrantLock lock = groupLockMap.get(task.getTask().taskGroup().groupUUID().toString());
        try{
            lock.lock();
            task.run();
        }finally {
            if(lock !=null)
                lock.unlock();
            this.idleThreads.incrementAndGet();
        }
    }

    /***
     * On Submission of new Task, it creates the lock object if not available in GroupLockMap and Create new wrapper of TaskWrapperFuture
     * and put task in queue for execution and return the {@link Future} Object
     * @param task Task to be executed by the executor. Must not be null.
     * @return
     */
    @Override
    public Future submitTask(Task task) {
        if(shouldShutDown.get())
            throw new RuntimeException("New task not accepted once shut down");
        TaskWrapperFuture future = new TaskWrapperFuture(task);
        groupLockMap.putIfAbsent(task.taskGroup().groupUUID().toString(), new ReentrantLock(true));
        try {
            this.tasks.put(future);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        return future;
    }


    /***
     * Once all the task is completed it will shut down task executor.
     */
    @Override
    public void shutDown(){
        this.shouldShutDown.set(true);
        try {
            while(this.idleThreads.get() != this.corePoolSize){
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            System.out.println("Interrupted Idle threads to shutdown executor ...");
        }

    }
}
