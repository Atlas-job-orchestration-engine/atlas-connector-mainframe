package com.example.jclcli.spool;

import com.example.jclcli.model.JobLifecycleState;
import com.example.jclcli.model.JobStatusResult;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SpoolParserTest {

    @Test
    void detectsSuccessAndFailureCodesInPrinterSpool() {
        List<String> lines = List.of(
                "****A START JOB  101 PAYJOB1  HERC01   PRINTER1",
                "IEF142I PAYJOB1 STEP1 - STEP WAS EXECUTED - COND CODE 0000",
                "****A END   JOB  101 PAYJOB1  PRINTER1",
                "****A START JOB  102 PAYJOB1  HERC01   PRINTER1",
                "IEF142I PAYJOB1 STEP1 - STEP WAS EXECUTED - COND CODE 0012",
                "****A END   JOB  102 PAYJOB1  PRINTER1",
                "****A START JOB  103 BADJCL   HERC01   PRINTER1",
                "IEF453I BADJCL - JOB FAILED - JCL ERROR - TIME=11.00.00",
                "****A END   JOB  103 BADJCL   PRINTER1",
                "****A START JOB  104 CRASH1   HERC01   PRINTER1",
                "IEF450I CRASH1 STEP1 - ABEND=S0C7 U0000",
                "****A END   JOB  104 CRASH1   PRINTER1"
        );

        SpoolParser.JobSlice latestPay = SpoolParser.findLatestJobSlice(lines, "PAYJOB1", null, 0);
        assertNotNull(latestPay);
        assertEquals("JOB00102", latestPay.jobId());
        SpoolParser.SpoolOutcome failOutcome = SpoolParser.analyzeSpoolOutput(latestPay.content(), 0);
        assertEquals(JobLifecycleState.FAILED, failOutcome.state());
        assertFalse(failOutcome.success());
        assertEquals("CC 0012", failOutcome.retcode());
        assertEquals("MAINFRAME_RC_NONZERO", failOutcome.failureCode());

        SpoolParser.JobSlice firstPay = SpoolParser.findLatestJobSlice(lines, "PAYJOB1", "JOB00101", 0);
        assertNotNull(firstPay);
        SpoolParser.SpoolOutcome okOutcome = SpoolParser.analyzeSpoolOutput(firstPay.content(), 0);
        assertEquals(JobLifecycleState.SUCCEEDED, okOutcome.state());
        assertTrue(okOutcome.success());
        assertEquals("CC 0000", okOutcome.retcode());

        SpoolParser.JobSlice badJcl = SpoolParser.findLatestJobSlice(lines, "BADJCL", null, 0);
        assertNotNull(badJcl);
        assertEquals("JCL_ERROR", SpoolParser.analyzeSpoolOutput(badJcl.content(), 0).failureCode());

        SpoolParser.JobSlice abend = SpoolParser.findLatestJobSlice(lines, "CRASH1", null, 0);
        assertNotNull(abend);
        SpoolParser.SpoolOutcome abendOutcome = SpoolParser.analyzeSpoolOutput(abend.content(), 0);
        assertEquals("ABEND", abendOutcome.failureCode());
        assertEquals("ABEND S0C7", abendOutcome.retcode());

        assertNull(SpoolParser.findLatestJobSlice(lines, "PAYJOB1", null, 6));

        List<JobStatusResult> listed = SpoolParser.listJobsFromPrinterLines("prod", "HERCULES_SOCKET", lines, "PAY");
        assertEquals(2, listed.size());
        assertEquals("JOB00101", listed.get(0).jobId());
        assertEquals("JOB00102", listed.get(1).jobId());
    }

    @Test
    void infersJes2ConsoleStates() {
        assertEquals(JobLifecycleState.INPUT,
                SpoolParser.inferStateFromConsoleText("$HASP890 JOB(MYJOB) STATUS=(AWAITING EXECUTION)", "MYJOB"));
        assertEquals(JobLifecycleState.ACTIVE,
                SpoolParser.inferStateFromConsoleText("JOB 12 MYJOB EXECUTING PRIO=9", "MYJOB"));
        assertEquals(JobLifecycleState.OUTPUT,
                SpoolParser.inferStateFromConsoleText("$HASP890 JOB(MYJOB) STATUS=(AWAITING OUTPUT)", "MYJOB"));
    }
}
