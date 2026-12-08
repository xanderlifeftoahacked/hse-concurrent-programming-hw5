package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        Objects.requireNonNull(request, "request");
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }

        if (request.startUris().isEmpty()) {
            return new CheckReport(false, Map.of());
        }

        CheckReport report = ScopedValue.where(CheckContext.CHECK_ID, request.checkId()).call(() -> crawl(request));
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }

        return report;
    }

    private CheckReport crawl(CheckRequest request) throws InterruptedException {
        long deadline = System.nanoTime() + request.timeout().toNanos();
        Semaphore total = new Semaphore(request.maxConcurrentRequests());
        Map<String, Semaphore> hosts = new ConcurrentHashMap<>();
        Set<URI> seen = new HashSet<>(request.startUris());
        Map<URI, LinkResult> results = new HashMap<>();
        List<Target> current = request.startUris().stream().map(uri -> new Target(uri, 0)).toList();

        for (int depth = 0; depth <= request.maxDepth() && !current.isEmpty(); depth++) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return new CheckReport(true, results);
            }

            Level level = runLevel(current, remaining, deadline, total, hosts, request.maxRequestsPerHost());

            for (Outcome outcome : level.outcomes) {
                Page page = outcome.page;
                LinkResult.Status status;
                Integer statusCode;

                if (outcome.error != null) {
                    status = LinkResult.Status.IO_ERROR;
                    statusCode = null;
                } else {
                    boolean ok = page.statusCode() >= 200 && page.statusCode() < 300;
                    status = ok ? LinkResult.Status.OK : LinkResult.Status.HTTP_ERROR;
                    statusCode = page.statusCode();
                }

                results.put(outcome.target.uri, new LinkResult(outcome.target.depth, status, statusCode));
            }

            if (level.timedOut) {
                return new CheckReport(true, results);
            }

            if (depth == request.maxDepth()) {
                break;
            }

            Set<URI> next = new LinkedHashSet<>();
            for (Outcome outcome : level.outcomes) {
                Page page = outcome.page;
                if (page == null || page.statusCode() < 200 || page.statusCode() >= 300) {
                    continue;
                }

                for (URI link : page.links()) {
                    PageUris.follow(outcome.target.uri, link).ifPresent(uri -> {
                        if (seen.add(uri)) {
                            next.add(uri);
                        }
                    });
                }
            }

            int nextDepth = depth + 1;
            current = next.stream().map(uri -> new Target(uri, nextDepth)).toList();
        }

        return new CheckReport(false, results);
    }

    private Level runLevel(List<Target> targets, long remaining, long deadline,
                           Semaphore total, Map<String, Semaphore> hosts, int hostLimit) throws InterruptedException {
        List<StructuredTaskScope.Subtask<Outcome>> subtasks = new ArrayList<>();

        try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<Outcome>awaitAll(),
                config -> config.withThreadFactory(threadFactory).withTimeout(Duration.ofNanos(remaining)))) {
            for (Target target : targets) {
                subtasks.add(scope.fork(() -> fetch(target, total, hosts, hostLimit)));
            }

            try {
                scope.join();
            } catch (StructuredTaskScope.TimeoutException ignored) {
            }
        }

        boolean timedOut = false;
        List<Outcome> outcomes = new ArrayList<>();

        for (StructuredTaskScope.Subtask<Outcome> subtask : subtasks) {
            if (subtask.state() == StructuredTaskScope.Subtask.State.SUCCESS) {
                Outcome outcome = subtask.get();
                if (outcome.completedAt - deadline < 0) {
                    outcomes.add(outcome);
                    continue;
                }
            }

            timedOut = true;
        }

        return new Level(outcomes, timedOut);
    }

    private Outcome fetch(Target target, Semaphore total, Map<String, Semaphore> hosts,
                          int hostLimit) throws InterruptedException {
        Semaphore host = hosts.computeIfAbsent(target.uri.getHost(), ignored -> new Semaphore(hostLimit));
        host.acquire();

        try {
            total.acquire();

            try {
                try {
                    Page page = fetcher.fetch(target.uri);
                    return new Outcome(target, page, null, System.nanoTime());
                } catch (IOException error) {
                    return new Outcome(target, null, error, System.nanoTime());
                }
            } finally {
                total.release();
            }
        } finally {
            host.release();
        }
    }

    private record Target(URI uri, int depth) {
    }

    private record Outcome(Target target, Page page, IOException error, long completedAt) {
    }

    private record Level(List<Outcome> outcomes, boolean timedOut) {
    }
}
