/*
 *  MIT License
 *
 *  Copyright (c) 2019 Michael Pogrebinsky - Distributed Systems & Cloud Computing with Java
 *
 *  Permission is hereby granted, free of charge, to any person obtaining a copy
 *  of this software and associated documentation files (the "Software"), to deal
 *  in the Software without restriction, including without limitation the rights
 *  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 *  copies of the Software, and to permit persons to whom the Software is
 *  furnished to do so, subject to the following conditions:
 *
 *  The above copyright notice and this permission notice shall be included in all
 *  copies or substantial portions of the Software.
 *
 *  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 *  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 *  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 *  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 *  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 *  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 *  SOFTWARE.
 */

import org.apache.zookeeper.*;

import java.io.File;
import java.io.IOException;

public class Autohealer implements Watcher {

    private static final String ZOOKEEPER_ADDRESS = "127.0.0.1:2181";
    private static final int SESSION_TIMEOUT = 3000;

    // Parent Znode where each worker stores an ephemeral child to indicate it is alive
    private static final String AUTOHEALER_ZNODES_PATH = "/workers";

    // Path to the worker jar
    private final String pathToProgram;

    // The number of worker instances we need to maintain at all times
    private final int numberOfWorkers;
    private ZooKeeper zooKeeper;

    public Autohealer(int numberOfWorkers, String pathToProgram) {
        this.numberOfWorkers = numberOfWorkers;
        this.pathToProgram = pathToProgram;
    }

    public void startWatchingWorkers() throws KeeperException, InterruptedException {
        if (zooKeeper.exists(AUTOHEALER_ZNODES_PATH, false) == null) {
            zooKeeper.create(AUTOHEALER_ZNODES_PATH, new byte[]{}, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        }
        launchWorkersIfNecessary();
    }

    public void connectToZookeeper() throws IOException {
        this.zooKeeper = new ZooKeeper(ZOOKEEPER_ADDRESS, SESSION_TIMEOUT, this);
    }

    public void run() throws InterruptedException {
        synchronized (zooKeeper) {
            zooKeeper.wait();
        }
    }

    public void close() throws InterruptedException {
        zooKeeper.close();
    }

    @Override
    public void process(WatchedEvent event) {
        switch (event.getType()) {
            case None:
                if (event.getState() == Event.KeeperState.SyncConnected) {
                    System.out.println("Successfully connected to Zookeeper");
                } else {
                    synchronized (zooKeeper) {
                        System.out.println("Disconnected from Zookeeper event");
                        zooKeeper.notifyAll();
                    }
                }
                break;
            case NodeChildrenChanged:
                // هذا الحدث يعني أن عاملاً قد انضم أو (الأهم) أن عاملاً قد توقف واختفت عقدته
                System.out.println("Worker list changed (Worker joined or crashed). Checking cluster health...");
                launchWorkersIfNecessary();
                break;
        }
    }

    private void launchWorkersIfNecessary() {
        try {
            // 1. جلب قائمة العمال الحاليين وتعيين مراقب (Watcher) لتلقي التغييرات المستقبلية
            // استخدام 'this' يضمن استدعاء دالة process عند حدوث تغيير (مثل موت عامل)
            java.util.List<String> children = zooKeeper.getChildren(AUTOHEALER_ZNODES_PATH, this);

            int currentActiveWorkers = children.size();
            int workersNeeded = numberOfWorkers - currentActiveWorkers;

            // 2. التحقق مما إذا كان هناك نقص في عدد العمال
            if (workersNeeded > 0) {
                System.out.println("Detected failure/shortage. Current workers: " + currentActiveWorkers +
                        ", Target: " + numberOfWorkers +
                        ". Launching " + workersNeeded + " new workers.");

                // 3. تشغيل عمال جدد لتعويض النقص
                for (int i = 0; i < workersNeeded; i++) {
                    startNewWorker();
                }
            } else {
                System.out.println("Cluster is healthy. Current workers: " + currentActiveWorkers);
            }

        } catch (KeeperException | InterruptedException | IOException e) {
            // طباعة الخطأ في حال حدوث مشكلة في الاتصال بـ Zookeeper أو تشغيل الملف
            e.printStackTrace();
        }
    }
    /**
     * Helper method to start a single worker
     * @throws IOException
     */
    /**
     * Helper method to start a single worker
     *
     * @throws IOException
     */
    private void startNewWorker() throws IOException {
        File file = new File(pathToProgram);

        // نستخدم المسار الكامل لملف الجافا الحالي لضمان التوافق
        String javaBin = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";

        ProcessBuilder builder = new ProcessBuilder(
                javaBin,
                "-jar",
                file.getAbsolutePath() // استخدام المسار المطلق للملف لتجنب مشاكل المسارات النسبية
        );

        // هذا السطر هو الأهم: سيجعل مخرجات وأخطاء العامل تظهر في شاشتك الحالية
        builder.inheritIO();

        System.out.println("Launching worker instance: " + builder.command());
        builder.start();
    }
}