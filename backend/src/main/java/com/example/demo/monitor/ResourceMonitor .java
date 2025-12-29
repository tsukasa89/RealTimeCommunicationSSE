package com.example.demo.monitor;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import oshi.SystemInfo;
import oshi.hardware.CentralProcessor;
import oshi.hardware.GlobalMemory;

import lombok.extern.slf4j.Slf4j;

/**
 * リソースモニタリングジョブ
 */
@Component
@ConditionalOnProperty(name = "settings.scheduling.job.resource-monitor.enabled", havingValue = "true")
@Slf4j
class ResourceMonitor {

    private final SystemInfo systemInfo = new SystemInfo();
    private final CentralProcessor processor = systemInfo.getHardware().getProcessor();
    private final GlobalMemory memory = systemInfo.getHardware().getMemory();
    private Runtime rt = Runtime.getRuntime();

    // 前回の CPU tick（使用率算出用）
    private long[] prevTicks = processor.getSystemCpuLoadTicks();

    /**
     * リソースモニタリングジョブ
     */
    @Scheduled(cron = "${settings.scheduling.job.resource-monitor.cron}")
    @Async
    void asyncExecute() {

        /* ---------- CPU ---------- */
        final double cpuLoad = processor.getSystemCpuLoadBetweenTicks(prevTicks);
        prevTicks = processor.getSystemCpuLoadTicks();

        /* ---------- Memory ---------- */
        final long totalMem = memory.getTotal();
        final long availMem = memory.getAvailable();
        final long usedMem = totalMem - availMem;

        /* ---------- JVM Memory ---------- */
        final long max = rt.maxMemory();
        final long total = rt.totalMemory();
        final long free = rt.freeMemory();
        final long used = total - free;

        if (log.isInfoEnabled()) {
            log.info(
                    "[SYS] CPU={}%, MemUsed={}MB / {}MB, [JVM] HeapUsed={}MB / {}MB (max={}MB)",
                    percent(cpuLoad), mb(usedMem), mb(totalMem), mb(used), mb(total), mb(max));
        }
    }

    /**
     * バイト数をMBに変換
     * 
     * @param bytes バイト数
     */
    private long mb(long bytes) {

        return bytes / 1024 / 1024;
    }

    /**
     * パーセンテージ文字列に変換
     * 
     * @param v 値(0.0～1.0)
     */
    private String percent(double v) {

        if (v < 0) {

            return "N/A";
        }

        return String.format("%.1f", v * 100);
    }
}

// @fomatter:off
/*
 * ネイティブメモリ確認
 * JVM 起動オプションに下記を指定
 * -XX:NativeMemoryTracking=summary
 * -XX:+UnlockDiagnosticVMOptions
 *
 * 実行後 jcmd コマンドで確認（pid は jps コマンドで確認）
 * $ jcmd <pid> VM.native_memory summary
 */
// @formatter:on