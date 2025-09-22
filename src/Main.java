import com.opentext.executor.entity.Task;
import com.opentext.executor.entity.TaskGroup;
import com.opentext.executor.constant.TaskType;
import com.opentext.executor.defination.TaskExecutor;
import com.opentext.executor.defination.impl.TaskExecutorImpl;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Main {
    public static void main(String[] args) {
        TaskExecutor executor = new TaskExecutorImpl(10);
        int i = 1;
        TaskGroup taskGroup = new TaskGroup(UUID.randomUUID());
        TaskGroup taskGroup1 = new TaskGroup(UUID.randomUUID());
        List<Future<String>> futureList = new ArrayList<>();
        while(i < 10){
            final int j = i;
            Future<String> f = executor.submitTask(new Task<String>(UUID.randomUUID(), i%2 == 0?taskGroup:taskGroup1, TaskType.READ, () -> {
                return String.format("This is Working task with id :: %s :: executed by %s",j,Thread.currentThread().getId());
            }));
            futureList.add(f);
            i++;
        }

        while(futureList.size() > 0){
            int j = 0;
            while(j < futureList.size()){
                if(!futureList.get(j).isDone())
                    continue;
                try {
                    System.out.println(futureList.remove(j).get(1000, TimeUnit.MILLISECONDS));
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                } catch (ExecutionException e) {
                    throw new RuntimeException(e);
                } catch (TimeoutException e) {
                    throw new RuntimeException(e);
                }
                j++;
            }

        }
        executor.shutDown();
        executor.submitTask(new Task<String>(UUID.randomUUID(), taskGroup1, TaskType.READ, () -> {
            return String.format("This is Working task with id :: executed by %s",Thread.currentThread().getId());
        }));

    }
}