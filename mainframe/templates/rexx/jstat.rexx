/* REXX - JSTAT: Native in-LPAR JES2 Job Status helper for BREXX370 on TK5 */
/* Usage from TSO: RX 'HERC01.EXEC(JSTAT)' 'JOBNAME'                        */
/* Output lines can be parsed by external scripts or CGI wrappers.         */

PARSE UPPER ARG targetJob .
IF targetJob = "" THEN DO
  SAY "ERROR: JOBNAME REQUIRED"
  EXIT 8
END

X = OUTTRAP("STAT.")
ADDRESS TSO "STATUS " || targetJob
RC_STAT = RC
X = OUTTRAP("OFF")

SAY "JSTAT_BEGIN JOB=" || targetJob || " TSO_RC=" || RC_STAT
DO i = 1 TO STAT.0
  line = STRIP(STAT.i)
  state = "UNKNOWN"
  SELECT
    WHEN POS("EXECUTING", line) > 0 THEN state = "ACTIVE"
    WHEN POS("AWAITING EXECUTION", line) > 0 THEN state = "INPUT"
    WHEN POS("ON OUTPUT QUEUE", line) > 0 THEN state = "OUTPUT"
    WHEN POS("NO JOBS FOUND", line) > 0 THEN state = "NOT_FOUND"
    OTHERWISE NOP
  END
  SAY "JOB_LINE STATE=" || state || " MSG=" || line
END
SAY "JSTAT_END"
EXIT 0
