/* ------------------------------------------------------------------ *
 * LPARAGNT - Persistent In-MVS LPAR Batch Event Push Agent           *
 * Runs as MVS Started Task (S LPARAGNT) inside each TK5 LPAR.        *
 * Watches MVS Master Trace Table (MTT) for JOB lifecycle events and  *
 * pushes HTTP/1.1 JSON callbacks directly to the external connector  *
 * on job termination (zero external HTTP polling).                   *
 * ------------------------------------------------------------------ */
lparagnt:
  lparId = 'prod'
  sid = strip(MVSVAR('SYSNAME'))
  cbHost = '127.0.0.1'
  cbPort = 9080
  cbPath = ''
  scanMs = 250
  hbSec = 30

  if ReadAll('AGNTPRM', 'cfg.', 'DDN') > 0 then do
    do ci = 1 to cfg.0
      cline = strip(cfg.ci)
      if cline = '' | left(cline, 1) = '#' | left(cline, 1) = '*' then iterate
      eq = pos('=', cline)
      if eq > 1 then do
        k = translate(strip(left(cline, eq - 1)))
        v = strip(substr(cline, eq + 1))
        if k = 'LPAR_ID' & v <> '' then lparId = lowerStr(v)
        else if k = 'SID' & v <> '' then sid = translate(v)
        else if k = 'CALLBACK_HOST' & v <> '' then cbHost = v
        else if k = 'CALLBACK_PORT' & datatype(v, 'NUM') then cbPort = v + 0
        else if k = 'CALLBACK_PATH' & v <> '' then cbPath = v
        else if k = 'SCAN_MS' & datatype(v, 'NUM') then scanMs = v + 0
        else if k = 'HEARTBEAT_SEC' & datatype(v, 'NUM') then hbSec = v + 0
      end
    end
  end
  if cbPath = '' then cbPath = '/internal/lpars/' || lparId || '/events'
  if scanMs < 100 then scanMs = 100

  drop jname. jmaxrc. jabend. jfcode. jjclerr. jsent.
  jname. = ''
  jmaxrc. = 0
  jabend. = ''
  jfcode. = ''
  jjclerr. = 0
  jsent. = 0

  arr = screate(4096)
  curmax = mttx('REFRESH', arr)
  if curmax < 0 then curmax = 0

  call tcpinit()
  call WTO 'LPARAGNT01I AGENT READY LPAR=' || lparId || ' SID=' || sid || ' CB=' || cbHost || ':' || cbPort
  call pushEvent 'AGENT_READY', '', '', 'ACTIVE', '', '', 'Agent started on SID=' || sid
  lastHb = time('S')

  running = 1
  do while running = 1
    call wait scanMs
    mrc = mttx(, arr)
    if mrc > curmax then do
      do k = mrc to curmax + 1 by -1
        mline = sget(arr, k)
        if shouldStop(mline) then do
          running = 0
          leave
        end
        call processMttLine mline
      end
      curmax = mrc
    end

    if curmax >= 3500 then do
      call sfree arr
      arr = screate(4096)
      curmax = mttx('REFRESH', arr)
      if curmax < 0 then curmax = 0
    end

    nowSec = time('S')
    if hbSec > 0 & (nowSec - lastHb >= hbSec | nowSec < lastHb) then do
      lastHb = nowSec
      call pushEvent 'HEARTBEAT', '', '', 'ACTIVE', '', '', 'Heartbeat from SID=' || sid
    end
  end

  call pushEvent 'AGENT_STOPPING', '', '', 'STOPPED', '', '', 'Agent stopping on SID=' || sid
  call WTO 'LPARAGNT02I AGENT STOPPED LPAR=' || lparId
  call sfree arr
  call tcpterm()
return 0

shouldStop: procedure
  parse arg line
  if pos('LPARAGNT0', line) > 0 then return 0
  if pos('Z EOD', line) > 0 then return 1
  if pos('$PJES2', line) > 0 then return 1
  if pos('P LPARAGNT', line) > 0 then return 1
  if pos('C LPARAGNT', line) > 0 then return 1
  if pos('LPARAGNT STOP', line) > 0 then return 1
return 0

processMttLine:
  parse arg line
  if word(line, 3) <> 'JOB' then return
  jnum = strip(word(line, 4))
  if datatype(jnum, 'NUM') = 0 then return
  jobId = 'JOB' || right(jnum, 5, '0')
  msg = strip(subword(line, 5))
  if msg = '' then return

  w1 = word(msg, 1)
  if w1 = '$HASP100' then do
    jn = strip(word(msg, 2))
    jname.jobId = jn
    jmaxrc.jobId = 0
    jabend.jobId = ''
    jfcode.jobId = ''
    jjclerr.jobId = 0
    jsent.jobId = 0
    return
  end

  if w1 = '$HASP373' then do
    jn = strip(word(msg, 2))
    if jname.jobId = '' then jname.jobId = jn
    if symbol('jsent.' || jobId) <> 'VAR' then jsent.jobId = 0
    return
  end

  if w1 = 'IEFACTRT' then return

  rcPos = pos('RC=', msg)
  if rcPos > 0 & pos('MAX COND CODE', msg) = 0 then do
    if jname.jobId = '' then jname.jobId = strip(w1)
    rcToken = word(substr(msg, rcPos + 3), 1)
    if datatype(rcToken, 'NUM') then do
      rcNum = rcToken + 0
      curMax = jmaxrc.jobId + 0
      if rcNum > curMax then jmaxrc.jobId = rcNum
    end
    return
  end

  if w1 = 'IEF450I' then do
    if jname.jobId = '' then jname.jobId = strip(word(msg, 2))
    abPos = pos('ABEND ', msg)
    if abPos > 0 then do
      abCode = strip(word(substr(msg, abPos + 6), 1))
      jabend.jobId = 'ABEND ' || abCode
      if abCode = 'S222' | abCode = 'S122' then jfcode.jobId = 'CANCELLED'
      else jfcode.jobId = 'ABEND'
    end
    return
  end

  if w1 = 'IEF453I' then do
    if jname.jobId = '' then jname.jobId = strip(word(msg, 2))
    jjclerr.jobId = 1
    jfcode.jobId = 'JCL_ERROR'
    return
  end

  if w1 = 'IEF452I' then do
    if jname.jobId = '' then jname.jobId = strip(word(msg, 2))
    jjclerr.jobId = 1
    jfcode.jobId = 'JCL_ERROR'
    call emitJob jobId, msg
    return
  end

  if w1 = '$HASP395' then do
    if jname.jobId = '' then jname.jobId = strip(word(msg, 2))
    call emitJob jobId, msg
    return
  end
return

emitJob:
  parse arg jobId, detail
  if jsent.jobId = 1 then return
  jsent.jobId = 1

  jn = jname.jobId
  if jn = '' then jn = jobId

  if jjclerr.jobId = 1 then do
    st = 'FAILED'
    ret = 'JCL ERROR'
    fc = 'JCL_ERROR'
  end
  else if jabend.jobId <> '' then do
    ret = jabend.jobId
    fc = jfcode.jobId
    if fc = '' then fc = 'ABEND'
    if fc = 'CANCELLED' then st = 'CANCELLED'
    else st = 'FAILED'
  end
  else do
    rcNum = jmaxrc.jobId + 0
    ret = 'CC ' || right(rcNum, 4, '0')
    st = 'ENDED'
    fc = ''
  end

  call pushEvent 'JOB_TERMINATED', jn, jobId, st, ret, fc, detail
return

pushEvent:
  parse arg evType, jn, jobId, st, ret, fc, detail
  body = '{' ||,
    '"eventType":"' || jsonEsc(evType) || '",' ||,
    '"lparId":"' || jsonEsc(lparId) || '",' ||,
    '"sid":"' || jsonEsc(sid) || '",' ||,
    '"jobName":"' || jsonEsc(jn) || '",' ||,
    '"jobId":"' || jsonEsc(jobId) || '",' ||,
    '"status":"' || jsonEsc(st) || '",' ||,
    '"retcode":"' || jsonEsc(ret) || '",' ||,
    '"failureCode":"' || jsonEsc(fc) || '",' ||,
    '"detail":"' || jsonEsc(detail) || '"' ||,
    '}'
  asciiBody = e2a(body)
  crlf = '0D0A'x
  req = e2a('POST ' || cbPath || ' HTTP/1.1') || crlf ||,
        e2a('Host: ' || cbHost || ':' || cbPort) || crlf ||,
        e2a('Content-Type: application/json') || crlf ||,
        e2a('Connection: close') || crlf ||,
        e2a('Content-Length: ' || length(asciiBody)) || crlf || crlf ||,
        asciiBody

  orc = tcpopen(cbHost, cbPort, 3)
  if orc = 0 then do
    fd = _fd
    call tcpsend fd, req, 2
    call tcpreceive fd, 2
    call tcpclose fd
  end
  else if evType = 'JOB_TERMINATED' then do
    call WTO 'LPARAGNT09W CALLBACK FAILED ' || jobId || ' RC=' || orc
  end
return

jsonEsc: procedure
  parse arg s
  out = ''
  do i = 1 to length(s)
    ch = substr(s, i, 1)
    if ch = '"' then out = out || '\"'
    else if ch = '\' then out = out || '\\'
    else out = out || ch
  end
return out

lowerStr: procedure
  parse arg s
return translate(s, 'abcdefghijklmnopqrstuvwxyz', 'ABCDEFGHIJKLMNOPQRSTUVWXYZ')

minVal: procedure
  parse arg a, b
  if a < b then return a
return b
