package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.TestExecutionSummary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Suite
@SelectClasses({
    RocketMQTest.class,
    RocketMQClientTest.class,
    RocketMQExtendedTest.class
})
@Slf4j
public class TestSuite {

    public static void main(String[] args) {
        log.info("Starting RocketMQ Test Suite");
        LauncherDiscoveryRequestBuilder requestBuilder = LauncherDiscoveryRequestBuilder.request()
                    .selectors(DiscoverySelectors.selectClass(RocketMQTest.class), 
                              DiscoverySelectors.selectClass(RocketMQClientTest.class),
                              DiscoverySelectors.selectClass(RocketMQExtendedTest.class));
        
        Launcher launcher = LauncherFactory.create();
        
        SummaryGeneratingListener summaryListener = new SummaryGeneratingListener();
        
        launcher.execute(requestBuilder.build(), summaryListener);
        
       TestExecutionSummary summary =  summaryListener.getSummary();
        
        log.info("Test Suite Execution Summary:");
        log.info("Tests started: {}", summary.getTestsFoundCount());
        log.info("Tests succeeded: {}", summary.getTestsSucceededCount());
        log.info("Tests failed: {}", summary.getTestsFailedCount());
        log.info("Tests aborted: {}", summary.getTestsAbortedCount());
        
        if (summary.getTestsFailedCount() > 0) {
            log.error("Some tests failed in the suite");
        } else {
            log.info("All tests passed in the suite");
        }
    }
}