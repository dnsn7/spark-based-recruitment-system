package LinkDataBase;

import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class HiveHttpServerScheduler {
    public static void main(String[] args) {
        // 创建一个单线程的 ScheduledExecutorService
        ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();

        // 定义要执行的任务
        Runnable task = new Runnable() {
            @Override
            public void run() {
                try {
                    // 先停止服务器
                    HiveHttpServer.stopServer();
                    // 再启动服务器
                    HiveHttpServer.startServer();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        };

        // 初始延迟 0 秒，之后每 2 秒执行一次任务
        executorService.scheduleAtFixedRate(task, 0, 2, TimeUnit.SECONDS);
    }
}