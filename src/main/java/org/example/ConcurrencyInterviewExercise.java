package org.example;

import lombok.SneakyThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Concurrency interview tasks - Java / ExecutorService
 * <p>
 * The following tasks are independent exercises.
 * Implementations are intentionally omitted or contain bugs to fix.
 * <p>
 * Rules for all tasks:
 * - Use ExecutorService (no raw Thread usage)
 * - Shut down executors correctly
 * - Do not change method signatures
 * - Prefer correctness over micro-optimizations
 */
public class ConcurrencyInterviewExercise {

    /**
     * Task 1 - Parallel file line counter
     * <p>
     * Goal:
     * Count the total number of lines across multiple files
     * concurrently and return the sum.
     * <p>
     * Requirements:
     * - One task per file
     * - Use Callable<Integer> and Future<Integer>
     * - No shared mutable counters
     */
    @SneakyThrows
    public static Long countLinesInFiles(List<Path> files) {
        ExecutorService executorService = Executors.newFixedThreadPool(files.size());

        List<Callable<Long>> tasks = files
                .stream()
                .map(path -> (Callable<Long>) () -> {
                    try (Stream<String> lines = Files.lines(path)) {
                        long count = lines.count();
                        System.out.println(path + " -> " + count);
                        return count;
                    } catch (IOException e) {
                        e.printStackTrace();
                        return 0L;
                    }
                })
                .toList();


        List<Future<Long>> futures = executorService.invokeAll(tasks);

        executorService.shutdown();

        return futures
                .stream()
                .mapToLong(future -> {
                    try {
                        return future.get();
                    } catch (InterruptedException | ExecutionException e) {
                        e.printStackTrace();
                        return 0L;
                    }
                })
                .sum();
    }

    /**
     * Task 2 - Concurrent squaring with ordering
     * Goal:
     * Given a List<Integer>, compute the square of each number
     * in parallel and return results in the SAME order as input.
     * <p>
     * Requirements:
     * - Submit all tasks before blocking for results
     * - Preserve ordering despite concurrent execution
     */
    public static List<Long> squareConcurrently(List<Long> numbers) throws Exception {
        ExecutorService executorService = Executors.newFixedThreadPool(numbers.size());

        List<Callable<Long>> tasks = numbers
                .stream()
                .map(number -> (Callable<Long>) () ->
                        number * number)
                .toList();


        List<Future<Long>> futures = executorService.invokeAll(tasks);
        executorService.shutdown();

        return futures
                .stream()
                .map(futureNumber -> {
                    try {
                        return futureNumber.get();
                    } catch (InterruptedException | ExecutionException e) {
                        e.printStackTrace();
                        return 0L;
                    }
                })
                .toList();
    }

    /**
     * Task 3 - Thread-safe counter (no synchronized)
     * <p>
     * Goal:
     * Run N concurrent tasks where each increments a shared counter
     * exactly once. Return the final counter value.
     * <p>
     * Requirements:
     * - Must be correct on every execution
     * - Do NOT use the synchronized keyword
     */
    private static Long counter = 0L;

    public static Long runTasks(Long taskCount) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(Math.toIntExact(taskCount));

        List<Callable<Long>> tasks = new ArrayList<>();

        IntStream.range(0, Math.toIntExact(taskCount))
                .forEach(i -> tasks.add(() -> 1L));

        List<Future<Long>> futures = executor.invokeAll(tasks);

        for (Future<Long> f : futures) {
            counter += f.get();
        }

        executor.shutdown();
        return counter;
    }


    /**
     * Task 4 - Bank account simulation (mutual exclusion)
     * <p>
     * Goal:
     * Implement a BankAccount supporting deposit and withdraw.
     * Execute concurrent transactions safely.
     * <p>
     * Requirements:
     * - Balance must never go negative
     * - Withdraw must fail if insufficient funds
     * - Use synchronized OR ReentrantLock
     */
    public static class BankAccount {
        private double balance;

        public BankAccount(double initialBalance) {
            this.balance = initialBalance;
        }

        public synchronized void deposit(double amount) {
            balance += amount;
        }

        public synchronized boolean withdraw(double amount) {
            if (balance >= amount) {
                balance -= amount;
                return true;
            }
            return false;
        }

        public double getBalance() {
            return balance;
        }
    }

    /**
     * Task 5 - Broken result collector
     * <p>
     * Goal:
     * Collect results from N concurrent tasks into a list.
     * <p>
     * Expected result:
     * collectResults(N) returns a list of size N
     * <p>
     * Current behavior:
     * - Sometimes throws exceptions
     * - Sometimes returns incorrect size
     * <p>
     * Constraints:
     * - ExecutorService must remain
     * - Method signature must not change
     */
    public static List<String> collectResults(int taskCount) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(taskCount);
        List<Future<String>> futures = new ArrayList<>();

        for (int i = 0; i < taskCount; i++) {
            final int taskId = i;
            futures.add(executor.submit(() -> "Result-" + taskId));
        }
        executor.shutdown();

        return futures
                .stream()
                .map(f -> {
                    try {
                        return f.get();
                    } catch (InterruptedException | ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                })
                .toList();
    }

    public static List<String> collectResultsInvokeAll(int taskCount) throws InterruptedException {
        ExecutorService executor = Executors.newFixedThreadPool(taskCount);
        List<Callable<String>> callables = new ArrayList<>();

        for (int i = 0; i < taskCount; i++) {
            int task = i;
            callables.add(() -> "Result-" + task);
        }

        List<Future<String>> futureList = executor.invokeAll(callables);
        executor.shutdown();

        return futureList
                .stream()
                .map(f -> {
                    try {
                        return f.get();
                    } catch (InterruptedException | ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                })
                .toList();
    }

    /**
     * Task 6 - Retry-on-failure task
     * <p>
     * Goal:
     * Execute a task that may fail and retry it up to maxAttempts times
     * before giving up.
     * <p>
     * Requirements:
     * - Task failures are reported via exceptions
     * - Stop retrying after max attempts
     * - Return the result on success, or throw the last exception on failure
     */
    public static <T> T retryTask(Callable<T> task, int maxAttempts) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<T> future = executor.submit(task);
        T result = null;
        boolean done = true;

        while (done) {
            try {
                result = future.get();
                executor.shutdown();
                done = false;
            } catch (ExecutionException e) {
                System.out.println("Caught exception remaining attempts: " + maxAttempts);
                if (maxAttempts <= 0) {
                    executor.shutdown();
                    throw e;
                }
                maxAttempts--;
            }
        }

        return Objects.requireNonNull(result);
    }

    public static void main(String[] args) throws Exception {
        Object object = retryTask(() -> {
            throw new RuntimeException("Thread exception");
        }, 2);
        System.out.println(object);
    }
}