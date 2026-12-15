package com.example.jclcli.jcl;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JclFormatterTest {

    @Test
    void sanitizesJobNamesToMvsRules() {
        assertEquals("MFJOB001", JclFormatter.sanitizeJobName(""));
        assertEquals("J1234567", JclFormatter.sanitizeJobName("123456789"));
        assertEquals("PAYROLL1", JclFormatter.sanitizeJobName("payroll-1!"));
        assertEquals("#BATCH$1", JclFormatter.sanitizeJobName("#batch$1extra"));
    }

    @Test
    void extractsAndPreservesJobCard() {
        String jcl = """
                //PAYJOB1  JOB (001),'PAYROLL',CLASS=A
                //STEP1    EXEC PGM=IEFBR14
                """;
        assertEquals("PAYJOB1", JclFormatter.extractJobName(jcl));
        assertEquals(jcl, JclFormatter.ensureJobCard(jcl, "FALLBACK"));

        String noCard = "//STEP1    EXEC PGM=IEFBR14\n";
        String withCard = JclFormatter.ensureJobCard(noCard, "myjob");
        assertEquals("MYJOB", JclFormatter.extractJobName(withCard));
    }

    @Test
    void rendersTemplatesAndTruncatesLinesTo80Cols() {
        String template = "//${JOBNAME} JOB (001),'TEST',CLASS=A\n//MSG DD *\n${MESSAGE}\n/*";
        String rendered = JclFormatter.renderTemplate(template, Map.of(
                "JOBNAME", "TSTJOB1",
                "MESSAGE", "X".repeat(95)));
        String deck = JclFormatter.format80ColumnDeck(rendered);
        for (String line : deck.split("\n")) {
            assertTrue(line.length() <= 80, "Line exceeded 80 chars: " + line.length());
        }
        assertTrue(deck.endsWith("\n"));
    }
}

