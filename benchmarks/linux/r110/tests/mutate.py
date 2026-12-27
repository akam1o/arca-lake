"""Mutation checks of the R-110 tooling tests: each protection removed in
turn and the tests run; every entry must end "killed". Run from
benchmarks/linux: python3 -I r110/tests/mutate.py [test_module ...]
[--name NAME ...] [--linux-only] [--json FILE] [--timeout S] [--jobs N]
[--accept-not-run-here] [--accept-excluded-tests] [--accept-flaky]
[--accept-errors] [--accept-broken].

Each mutant runs in a fresh temporary copy of the tools (the working tree
is only read, so an interrupted run never leaves it mutated), with no
bytecode cache read or written by the test process (no ``__pycache__``
copied, ``-B``, an empty ``pycache_prefix``), and the test process
records the sha256 of every source it compiles: a mutant counts only when
the mutated file was compiled from exactly the mutated text (or, imported
only by the tests' own processes, when the bytecode they wrote for it is
the mutant's code). Each test module first runs without a mutant (its
control); tests that fail there are left out of its mutants' verdicts.

Outcomes: killed (a test failed, or errored on the mutant's behaviour,
or the run ended with an exception raised through the mutated code; the
killing tests must pass when run again on an unmutated tree); flaky
(every killing test also fails unmutated); survived; broken mutant (the mutant does not compile, or a name, syntax
or import error in the mutated file); timeout and a test process killed
by a signal (killed only for the entries in ``TIMEOUT_DETECTS`` and
``DIED_DETECTS``, each with its reason); not run here (``LINUX_ONLY`` off
Linux); error (anything else: no proof of the source, a control that does
not load, an environment error such as ``OSError`` or, also through the
mutated code, a limit of the machine such as EMFILE or ENOSPC, a crash).
The run exits 1 for any outcome but killed, and for tests left out by
the controls, unless the matching --accept-* option is given.

The processes a test process starts, also in sessions of their own, carry
a marker in their environment and are killed when it ends (a timeout or
an interrupt included); a process that clears its environment is not
found by it."""
import concurrent.futures, hashlib, json, marshal, os, shutil, signal, subprocess, sys, tempfile, threading
# (name, file, original, replacement[, test module]): the module defaults
# to test_load.
muts = [
 ("token bucket bypassed", "r110/budget.py", "if self._tokens >= 1.0 - 1e-9 and (reserved or not self._reserved_token_waiting):", "if True:"),
 ("attempt limit removed", "r110/budget.py", 'if self._attempts + 1 > self.limits["max_attempts"]:', "if False:"),
 ("body budget removed", "r110/budget.py", 'elif self._body + body_bytes > self.limits["max_body_bytes"]:', "elif False:"),
 ("concurrency slot removed", "r110/budget.py", "                    free = self._inflight < c and self._inflight - self._reserved_inflight < c - self._reserved", "                    free = True"),
 ("live limit removed", "r110/budget.py", 'if new_live and self._live + 1 > self.limits["max_live"]:', "if False:"),
 ("reject pause removed", "r110/load.py", "                    if self.clock.sleep(delay, self.budget._cancel):\n                        return\n                else:", "                    pass\n                else:"),
 ("ledger failure ignored", "r110/load.py", '''            try:
                self.ledger.write(rec)
            except ledger_mod.LedgerFailure:
                self.stop("ledger-failure")
                raise budget_mod.Stopped("ledger-failure") from None''', '''            try:
                self.ledger.write(rec)
            except ledger_mod.LedgerFailure:
                pass'''),
 ("unknown taken as not applied", "r110/ledger.py", "        else:\n            cur.add(new)\n            pending.setdefault(key, set()).add(new)\n    return state", "        else:\n            pass\n    return state"),
 ("stop file ignored", "r110/budget.py", "        rec = self.stop_file.reason()\n", "        rec = None\n"),
 ("resume allowed", "r110/budget.py", "os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)\n        except FileExistsError:\n            os.close(fd)", "os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)\n        except FileExistsError:\n            os.close(fd)"),
 ("load ignores the heartbeat", "r110/load.py", "            if stale:\n                self.budget.stop(\"heartbeat-lost\", \"load\")", "            if False:\n                pass"),
 ("heartbeat replay accepted", "r110/common.py", '(self.seq is None or rec["seq"] > self.seq)', "True", "test_guard"),
 ("first heartbeat not awaited", "r110/common.py", "self.fresh_until = clock.monotonic() + timeout", "self.fresh_until = float('inf')", "test_guard"),
 ("service identity not checked", "r110/proc.py", "    c = check(rec)\n    if c != \"same\":\n        return c\n    try:\n        os.kill", "    try:\n        os.kill", "test_guard"),
 ("blind check passes", "r110/guard.py", "        except (OSError, ValueError):\n            return \"monitor-failed\", \"guard\"", "        except (OSError, ValueError):\n            pass", "test_guard"),
 ("load group not stopped", "r110/guard.py", "        stop = proc.stop_group(pgid, self.clock)", "        stop = {\"confirmed\": True, \"state\": \"empty\", \"signals\": []}", "test_guard"),
 ("TERM only", "r110/proc.py", "((signal.SIGTERM, term_wait), (signal.SIGKILL, kill_wait))", "((signal.SIGTERM, term_wait),)", "test_guard"),
 ("watchdog beats on a failed round", "r110/watchdog.py", "        if required_ok and not any(common.reason_class(b[0]) in (\"resource\", \"monitor\") for b in out):\n            self.beat()", "        self.beat()", "test_guard"),
 ("watchdog takes a missing reading as healthy", "r110/watchdog.py", "            except KeyError as e:\n                out.append((\"monitor-failed\"", "            except KeyError as e:\n                continue\n                out.append((\"monitor-failed\"", "test_guard"),
 ("sampler: a vanished file is an error", "r110/sampler.py", "                except FileNotFoundError:\n                    vanished = True\n                    break", "                except FileNotFoundError:\n                    raise", "test_sampler"),
 ("sampler: vanishing gives zeros", "r110/sampler.py", "            return \"partial\", {}, str(e)", "            return \"ok\", {\"apparent_bytes\": {\"value\": 0, \"unit\": \"bytes\"}}, None", "test_sampler"),
 ("sampler: an absent family passes", "r110/sampler.py", "    if missing:\n        return \"partial\", values", "    if False:\n        return \"partial\", values", "test_sampler"),
 ("sampler: a line being written is counted", "r110/sampler.py", "        end = data.rfind(b\"\\n\") + 1", "        end = len(data)", "test_sampler"),
 ("sampler: rotation ignored", "r110/sampler.py", "        if size < self.offset:", "        if False:", "test_sampler"),
 ("sampler: unbounded output", "r110/sampler.py", "            if self.written + len(line) > self.cfg[\"max_out_bytes\"]:", "            if False:", "test_sampler"),
 ("sampler: other errors hidden", "r110/sampler.py", "        except OSError as e:\n            return \"error\", {}, f\"{errno", "        except OSError as e:\n            return \"ok\", {}, f\"{errno", "test_sampler"),
 ("driver: no --execute needed", "r110/driver.py", "    if not a.execute:\n        print(", "    if False:\n        print(", "test_driver"),
 ("driver: approval not checked", "r110/driver.py", "        approval = check_approval(a.approval, sha, a.command, now, duration,\n", "        approval = (lambda *_a, **_k: {})(a.approval, sha, a.command, now, duration,\n", "test_driver"),
 ("driver: approval window ignored", "r110/driver.py", "    if not w0 <= now <= w1:", "    if False:", "test_driver"),
 ("driver: approval of another config accepted", "r110/driver.py", "    if a.get(\"config_sha256\") != config_sha:", "    if False:", "test_driver"),
 # budget.allocate (called by validate) refuses the same limits (above the
 # plan's or not finite): a second layer; the check is tested on its own.
 ("driver: looser limits accepted", "r110/driver.py", "        if k not in budget.DEFAULTS or not budget.valid_limit(v) or v > budget.DEFAULTS[k]:", "        if k not in budget.DEFAULTS or not budget.valid_limit(v):", "test_driver"),
 ("driver: looser judgement accepted", "r110/driver.py", "        if judge.VALUES.get(k) != v:", "        if False:", "test_driver"),
 ("driver: evidence overwritten", "r110/driver.py", "        os.mkdir(self.dir)", "        os.makedirs(self.dir, exist_ok=True)", "test_driver"),
 ("driver: evidence failure passes", "r110/driver.py", "            if self.result[\"outcome\"] == judge.PASSED:\n                self.result[\"outcome\"] = judge.INCONCLUSIVE", "            pass", "test_driver"),
 ("driver: stage exit not enforced", "r110/driver.py", "        if not ok and not self.stop:\n            # Its", "        if False:\n            # Its", "test_driver"),
 ("judge: integrity stop not a failure", "r110/judge.py", "    if cls == \"integrity\" or forbidden or", "    if forbidden or", "test_driver"),
 ("judge: forbidden counters ignored", "r110/judge.py", "    if cls == \"integrity\" or forbidden or", "    if cls == \"integrity\" or", "test_driver"),
 ("judge: sample gaps allowed", "r110/judge.py", "    return all(b - a <= factor * interval_ms for a, b in zip(ts, ts[1:]))", "    return True", "test_driver"),
 ("judge: C2 D1 pending ignored", "r110/judge.py", "        if p0 > 0:", "        if False:", "test_driver"),
 ("judge: C2 probes not bounded", "r110/judge.py", "        freed = decrease + probe_puts * shard", "        freed = decrease", "test_driver"),
 ("judge: C2 du not checked", "r110/judge.py", "            if abs(d - (sg + sd)) > v[\"c2_du_tolerance\"] * (sg + sd):", "            if False:", "test_driver"),
 ("judge: C5 incomplete passes", "r110/judge.py", "    if not vr.get(\"complete\") or mf is None or sc is None:\n        return verdict(\"C5\", INCONCLUSIVE, [\"the verification, the manifests or the scrub incomplete\"])\n", "    if False:\n        return verdict(\"C5\", INCONCLUSIVE, [\"the verification, the manifests or the scrub incomplete\"])\n", "test_driver"),
 ("remote: teardown without marker", "r110/remote.py", "[ \\\"$(cat {Q(d)}/{MARK} 2>/dev/null)\\\" = {Q(rid)} ] && rm", "rm", "test_driver"),
 ("remote: a running process not reported", "r110/remote.py", "        print(\"alive %s (%s, group %s)\" % (name, c, g)); bad = 1", "        pass", "test_driver"),
 ("remote: smoke guard stops main services", "r110/remote.py", "*([] if sub else [\"--services\", f\"{self.run_dir}/services\"]),", "\"--services\", f\"{self.run_dir}/services\",", "test_driver"),
 ("remote: setup reuses directories", "r110/remote.py", "        self.ssh(f\"[ ! -e {Q(self.run_dir)} ] && [ ! -e {Q(self.fdb_data)} ] || \"\n                 f\"{{ echo 'run directories exist' >&2; exit 1; }}; \"\n", "        self.ssh(\"true; \"\n", "test_driver"),
 # Review findings (second round).
 ("load: NaN limits accepted", "r110/budget.py", "    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v > 0", "    return True"),
 ("load: bucket and list not in the ledger", "r110/load.py", "            try:\n                self.ledger.write(rec)\n            except ledger_mod.LedgerFailure:\n                self.stop(\"ledger-failure\")\n                raise budget_mod.Stopped(\"ledger-failure\") from None\n            handed = True\n            r = self._client()", "            try:\n                if op in (\"PUT\", \"DELETE\", \"GET\"):\n                    self.ledger.write(rec)\n            except ledger_mod.LedgerFailure:\n                self.stop(\"ledger-failure\")\n                raise budget_mod.Stopped(\"ledger-failure\") from None\n            handed = True\n            r = self._client()"),
 ("load: outcome write failure ignored", "r110/load.py", "            try:\n                self.ledger.write(out)\n            except ledger_mod.LedgerFailure:\n                self.stop(\"ledger-failure\")\n                raise budget_mod.Stopped(\"ledger-failure\") from None", "            try:\n                self.ledger.write(out)\n            except ledger_mod.LedgerFailure:\n                pass"),
 ("load: verify ledger failure ignored", "r110/load.py", "                except ledger_mod.LedgerFailure:\n                    self.stop(\"ledger-failure\")\n                    raise budget_mod.Stopped(\"ledger-failure\") from None\n            with lock:", "                except ledger_mod.LedgerFailure:\n                    pass\n            with lock:"),
 ("load: 5xx does not stop", "r110/load.py", "        if r.status >= 500 and r.status != 503:\n            self.stop(\"unexpected-5xx\")", "        pass"),
 ("load: refused new key keeps its slot", "r110/load.py", "            if new_live and (result in (\"refused\", \"not-sent\") or (result is None and not handed)):", "            if new_live and result is None and not handed:"),
 ("load: connection refused taken as sent", "r110/s3.py", "            if self._c.sock is None:\n                # A failed connection sends nothing: ``not-sent``, not unknown.\n                self._c.connect()\n", ""),
 ("load: probe failures ignored", "r110/load.py", "                if bad >= failures or slow:\n                    self.stop(\"probe\")\n                    return \"probe-rule\"", "                pass"),
 ("watchdog: arguments not quoted", "r110/watchdog.py", "    return \" \".join([\"python3\", \"-I\", \"-\"] + [shlex.quote(str(a)) for a in argv])", "    return \" \".join([\"python3\", \"-I\", \"-\"] + [str(a) for a in argv])", "test_guard"),
 ("guard: signals itself (pid)", "r110/guard.py", "        if rec[\"pid\"] in mine:", "        if False:", "test_guard"),
 ("guard: signals the guard records", "r110/guard.py", "KEEP_PREFIXES = (\"guard\", \"sampler\", \"sentinel\")", "KEEP_PREFIXES = (\"sampler\", \"sentinel\")", "test_guard"),
 ("guard: stop file unread after the load exits", "r110/guard.py", "                rec = self.stop_file.reason()\n                if rec is not None:\n                    reason, source = rec.get(\"reason\", \"stop-file-unreadable\"), \"stop-file\"\n                break", "                break", "test_guard"),
 ("guard: NaN accepted", "r110/guard.py", "    if not all(math.isfinite(x) and x > 0 for x in nums):", "    if False:", "test_guard"),
 ("watchdog: guard loss ignored", "r110/watchdog.py", "            if g == \"gone\":\n                out.append((\"guard-lost\", {}))", "            pass", "test_guard"),
 ("watchdog: NaN accepted", "r110/watchdog.py", "            if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v)\n                                  or v <= 0):", "            if False:", "test_guard"),
 ("proc: a null identity matches", "r110/proc.py", "    if not valid(rec):\n        return \"invalid\"\n    try:\n        tok", "    try:\n        tok", "test_guard"),
 ("judge: a stop with every criterion met passes", "r110/judge.py", "all(r[\"outcome\"] == PASSED for r in res) and not stop and not unwatched and not probe_lost:", "all(r[\"outcome\"] == PASSED for r in res) and not unwatched and not probe_lost:", "test_driver"),
 ("judge: unsampled protections pass", "r110/judge.py", "all(r[\"outcome\"] == PASSED for r in res) and not stop and not unwatched and not probe_lost:", "all(r[\"outcome\"] == PASSED for r in res) and not stop and not probe_lost:", "test_driver"),
 ("judge: C3a one probe enough", "r110/judge.py", "    need = int(v[\"c3a_hold_s\"] // v[\"c3a_probe_interval_s\"])", "    need = 1", "test_driver"),
 ("judge: no-outcome probe dropped", "r110/judge.py", "        out.append(\"no-outcome\" if o is None else o[\"result\"])", "        if o is not None:\n            out.append(o[\"result\"])", "test_driver"),
 ("judge: partial samples dropped", "r110/judge.py", "        if s.get(\"target\") != target or s.get(\"status\") not in (\"ok\", \"partial\"):", "        if s.get(\"target\") != target or s.get(\"status\") != \"ok\":", "test_driver"),
 ("driver: stale values used", "r110/driver.py", "                if now - x[\"ended_wall_ms\"] > 2 * self.iv_ms:\n                    return None\n                return", "                return", "test_driver"),
 ("driver: exception not a stop", "r110/driver.py", "                except Exception as e:  # noqa: BLE001 - a failure of the driver is a stop", "                except ZeroDivisionError as e:", "test_driver"),
 ("driver: stage 7 stop unseen", "r110/driver.py", "        self.tl[\"7\"][\"verify\"] = r\n        if self._stopped(\"7\"):\n            return False", "        self.tl[\"7\"][\"verify\"] = r", "test_driver"),
 ("driver: final stop record not read", "r110/driver.py", "                rec = self.c.stop_record()\n                if rec:\n                    self.stop = dict(rec, stage=self.current)", "                pass", "test_driver"),
 ("driver: refusal not held for D1", "r110/driver.py", "            return self.clock.monotonic() >= d1_done + CHAIN_S and self._quiet(s)", "            return self._quiet(s)", "test_driver"),
 ("driver: drain escalation ignored", "r110/driver.py", "                d[\"services\"] = self.c.stop_services()", "                pass", "test_driver"),
 ("driver: approval scope unchecked", "r110/driver.py", "    if not isinstance(sc, list) or not all(isinstance(x, str) and x in SCOPES for x in sc):", "    if False:", "test_driver"),
 ("driver: approval window unbounded", "r110/driver.py", "    if not w0 < w1 or w1 - w0 > datetime.timedelta(hours=MAX_WINDOW_H):", "    if False:", "test_c3_binary"),
 ("remote: teardown on a failed check", "r110/remote.py", "        if rc != 0 or not lines or not lines[-1].startswith(\"checked \") or len(lines) > 1:", "        if lines and not lines[-1].startswith((\"checked \", \"unreadable\")):", "test_driver"),
 ("remote: ledger unchecked", "r110/remote.py", "                ledger_mod._fill(self._ledger, io.BytesIO(data[:end]), path, self._ledger_lines + 1)", "                for x in data[:end].splitlines():\n                    self._ledger.append_body(x.split(b' ', 1)[1])", "test_driver"),
 ("remote: smoke budget not reserved", "r110/budget.py", "        main[k] = approved[k] - sum(share[k] for share in smoke.values())", "        main[k] = approved[k]", "test_driver"),
 # Review findings (third round).
 ("remote: sub-runs share the main bucket", "r110/remote.py", "\"--bucket\", f\"r110-{sub}\" if sub else \"r110\",", "\"--bucket\", \"r110\",", "test_driver"),
 ("remote: smoke-hb without its bucket", "r110/remote.py", "        self._send(d, 1, {\"kind\": \"create-bucket\"})\n        self._send(d, 2, {\"kind\": \"put\", \"keys\": [f\"s{i}\" for i in range(10_000)], \"rate\": 2})", "        self._send(d, 1, {\"kind\": \"put\", \"keys\": [f\"s{i}\" for i in range(10_000)], \"rate\": 2})", "test_driver"),
 ("remote: smoke takes the load's own stop for the guard's", "r110/remote.py", "and g.get(\"reason\") == \"heartbeat-lost\" and g.get(\"source\") == \"guard\"", "", "test_driver"),
 ("remote: smoke load reads the heartbeat", "r110/remote.py", "*([\"--heartbeat\", hb, \"--heartbeat-id\", self.cfg[\"run_id\"]] if heartbeat else []),", "\"--heartbeat\", hb, \"--heartbeat-id\", self.cfg[\"run_id\"],", "test_driver"),
 ("guard: SIGTERM ignored", "r110/guard.py", "        if getattr(self, \"terminated\", False):\n            return \"operator\", \"guard\"", "", "test_guard"),
 ("driver: a sampling gap ends the hold", "r110/driver.py", "            if hold_on and self._left(s, 3):", "            if hold_on and not self._admission(s, 3):", "test_driver"),
 ("driver: C3a judged with a probe in flight", "r110/driver.py", "        res = self.c.wait_step(n, deadline)\n", "        res = {}\n", "test_driver"),
 # A second layer as "driver: looser limits accepted" above.
 ("driver: NaN limits accepted", "r110/driver.py", "        if k not in budget.DEFAULTS or not budget.valid_limit(v) or v > budget.DEFAULTS[k]:", "        if k not in budget.DEFAULTS or v > budget.DEFAULTS[k]:", "test_driver"),
 ("driver: retained record unchecked", "r110/driver.py", "            raise ConfigError(\"retained_record: every host -> {absolute directory -> sha256 of its listing} \"\n                              \"(0.2.0 plan §5)\")", "            pass", "test_driver"),
 ("driver: stale against the newest sample", "r110/driver.py", "                if now - x[\"ended_wall_ms\"] > 2 * self.iv_ms:", "                if max(y[\"ended_wall_ms\"] for y in samples) - x[\"ended_wall_ms\"] > 2 * self.iv_ms:", "test_driver"),
 ("judge: a no-outcome probe passes", "r110/judge.py", "    elif not reasons and \"no-outcome\" in probes:", "    elif False:", "test_driver"),
 ("judge: C3b no-outcome PUTs pass", "r110/judge.py", "        if acked + open_ >= v[\"c3b_ack_fraction\"] * len(ops) and not refused:", "        if acked + open_ >= v[\"c3b_ack_fraction\"] * len(ops):", "test_driver"),
 # F1-F8 (the third review round's findings).
 ("F1: background steps run in line", "r110/load.py", "            if s.get(\"background\"):", "            if False:", "test_integration"),
 ("F2: the churn deletes a protected key", "r110/load.py", "old = next((key for key in self.live_order if key not in self.protected), None)", "old = next(iter(self.live_order), None)", "test_integration"),
 ("F2: the probe does not protect its key", "r110/load.py", "        with self._lock:\n            self.protected.add(key)\n        self._probe_end.clear()", "        self._probe_end.clear()", "test_integration"),
 ("F2: no dedicated baseline object", "r110/driver.py", "                   {\"kind\": \"put\", \"keys\": [BASE_KEY]}]},", "                   ]},", "test_integration"),
 ("F3: an unreadable process table is empty", "r110/proc.py", "    except Unknown:\n        return \"unknown\"\n    return \"alive\"", "    except Unknown:\n        return \"empty\"\n    return \"alive\"", "test_guard"),
 ("F3: an uncheckable process is gone", "r110/proc.py", "    except Unknown:\n        return \"unknown\"\n    if cwd is None:", "    except Unknown:\n        return \"gone\"\n    if cwd is None:", "test_guard"),
 ("F3: EPERM taken as stopped", "r110/proc.py", "        st = group_state(pgid)\n        if st == \"empty\":\n            return {\"confirmed\": True, \"state\": st, \"signals\": sent}\n        sent.append", "        st = group_state(pgid)\n        if st == \"empty\" or (sent and sent[-1][1] == \"denied\"):\n            return {\"confirmed\": True, \"state\": st, \"signals\": sent}\n        sent.append", "test_guard"),
 ("F3: the load reaped before its group is stopped", "r110/guard.py", "        stop = proc.stop_group(pgid, self.clock)\n", "        child.wait()\n        stop = proc.stop_group(pgid, self.clock)\n", "test_guard"),
 ("F3: a missing started.list passes", "r110/remote.py", "    print(\"unverified: no started.list: %s\" % e); sys.exit(1)", "    started = []", "test_driver"),
 ("F3: teardown after an unconfirmed stop", "r110/remote.py", "        if unconfirmed:", "        if False:", "test_driver"),
 ("F4: the watchdog ends at an anomaly", "r110/watchdog.py", "                    self.stop(reason, detail)\n            n += 1", "                    self.stop(reason, detail)\n                    return 2\n            n += 1", "test_integration"),
 ("F4: no alarm", "r110/watchdog.py", "                self.alarm(reason, detail)\n", "", "test_integration"),
 ("F4: the sentinel ignores alarms", "r110/guard.py", "        a = self.alarm()\n        if a:", "        a = None\n        if a:", "test_integration"),
 ("F4: the sentinel ignores the heartbeat", "r110/guard.py", "        r = self.hb.check()\n        if r:\n            return r, {\"source\": \"sentinel\"}", "        r = None", "test_integration"),
 ("F4: the sentinel passes a blind check", "r110/guard.py", "        except (OSError, ValueError) as e:\n            return \"monitor-failed\", {\"source\": \"sentinel\"", "        except (OSError, ValueError) as e:\n            return None\n            return \"monitor-failed\", {\"source\": \"sentinel\"", "test_integration"),
 ("F4: an anomaly holds the heartbeat back", "r110/watchdog.py", "        if required_ok and not any(common.reason_class(b[0]) in (\"resource\", \"monitor\") for b in out):", "        if required_ok and not out:", "test_guard"),
 ("F5: the memory limit not passed", "r110/remote.py", "\"-L\", f\"{self.fdb_data}/l\", \"--memory\", self.cfg[\"fdb_memory\"],", "\"-L\", f\"{self.fdb_data}/l\",", "test_driver"),
 ("F5: an undetermined memory limit runs", "r110/driver.py", "        if execute:\n            raise ConfigError(\"fdb_memory undetermined", "        if False:\n            raise ConfigError(\"fdb_memory undetermined", "test_driver"),
 ("F6: the run's remaining time not applied", "r110/remote.py", "            lim[\"run_seconds\"] = max(1, min(lim[\"run_seconds\"], int(remaining_s)))", "            pass", "test_driver"),
 ("F6: smoke shares that do not fit pass", "r110/budget.py", "        if main[k] <= 0:", "        if False:", "test_driver"),
 ("F8: walk errors ignored", "r110/watchdog.py", "                    for d, _, files in os.walk(root, onerror=fail):", "                    for d, _, files in os.walk(root):", "test_integration"),
 ("F8: an unreadable kernel log is no alert", "r110/watchdog.py", "        if r.returncode != 0 or \"No journal files\" in said", "        if r.returncode != 0 and \"No journal files\" in said", "test_integration"),
 ("F8: any monitoring may be optional", "r110/driver.py", "    if not isinstance(opt, list) or not set(opt) <= {\"kernel_log\", \"swap\"}:", "    if False:", "test_driver"),
 # Review of #24 (fourth round).
 ("H1: a process with its main thread gone is dead", "r110/proc.py", "                if state in (\"Z\", \"X\") and threads_alive(int(n)):", "                if False:", "test_guard"),
 ("H2: the guard records no load", "r110/guard.py", "        if getattr(self.args, \"record_dir\", None) and not self.record_load(child):", "        if False:", "test_guard"),
 ("H2: teardown waits less than the guard", "r110/remote.py", "GUARD_STOP_S = 180", "GUARD_STOP_S = 30", "test_driver"),
 ("M1: the sentinel unwatched", "r110/watchdog.py", "            if k == \"gone\":\n                out.append((\"sentinel-lost\", {}))", "            pass", "test_guard"),
 ("malformed stop file crashes", "r110/common.py", "        if not isinstance(rec, dict) or not isinstance(rec.get(\"reason\"), str):\n            return {\"reason\": \"stop-file-unreadable\", \"detail\": text[:200]}\n        return rec", "        return rec", "test_integration"),
 ("L1: a record without its group", "r110/proc.py", "        and isinstance(rec.get(\"pgid\"), int) and not isinstance(rec[\"pgid\"], bool) and rec[\"pgid\"] > 1", "        and True", "test_guard"),
 ("L3: an unconfirmed guard ended", "r110/watchdog.py", "            unconfirmed = res.get(\"group_empty\") is False or res.get(\"services_confirmed\") is False", "            unconfirmed = res.get(\"services_confirmed\") is False", "test_integration"),
 ("P1: a slow probe answer passes", "r110/load.py", "                if bad >= failures or slow:", "                if bad >= failures:", "test_load"),
 ("P1: no live headroom", "r110/load.py", "live_cap=self.budget.limits[\"max_live\"] - headroom)", "live_cap=self.budget.limits[\"max_live\"])", "test_integration"),
 ("P1: a full live set ends the hold", "r110/load.py", "                    self._count(f\"{kind}-live-limit\")", "                    break", "test_load"),
 ("P1: protection counters judged only afterwards", "r110/driver.py", "            bad = self.protection(samples)", "            bad = None", "test_driver"),
 ("P1: approval window only at the start", "r110/driver.py", "    if end > w1:", "    if False:", "test_c3_binary"),
 ("P1: recovery only taken as recovered", "r110/driver.py", "        return v is not None and v >= 3", "        return v == 3", "test_driver"),
 ("P1: a live slot leaks in the waits", "r110/budget.py", "            if new_live:\n                self.live_release()\n            raise", "            raise", "test_load"),
 ("P1: a late unknown write forgotten", "r110/ledger.py", "            state[key] = {new} | pending.get(key, set())", "            state[key] = {new}", "test_load"),
 ("P1: a failing step finishes", "r110/load.py", "                except Exception:  # noqa: BLE001 - a worker that fails stops the run, never silently\n                    self.stop(\"load-error\")", "                except Exception:  # noqa: BLE001 - a worker that fails stops the run, never silently\n                    pass", "test_load"),
 ("P1: an interrupt not a stop", "r110/driver.py", "                except KeyboardInterrupt:\n                    self._stop(st[\"stage\"], \"operator\", detail=\"interrupted (SIGINT)\")\n                    break", "", "test_driver"),
 ("P1: probe keys left after stage 5", "r110/driver.py", "        if probes and not self.run_step(", "        if False and not self.run_step(", "test_integration"),
 ("P1: system FDB hosts optional", "r110/driver.py", "    if not isinstance(sf, list) or not sf or not set(sf) <= set(cfg[\"hosts\"]):", "    if False:", "test_driver"),
 # Re-review of #24.
 ("a stop's ssh shorter than the stop", "r110/remote.py", "                          timeout=1.5 * wait + 60).strip()", "                          timeout=120).strip()", "test_driver"),
 ("protection unchecked in a running step", "r110/driver.py", "        r = self.c.run_step(step, deadline, check=check)", "        r = self.c.run_step(step, deadline)", "test_driver"),
 ("a load record replaced", "r110/guard.py", "        return common.link_new(os.path.join(d, name + \".json\"), json.dumps(ident))", "        common.atomic_write_json(os.path.join(d, name + \".json\"), ident)\n        return True", "test_guard"),
 ("an unconfirmed sentinel ended", "r110/watchdog.py", "            unconfirmed = res.get(\"group_empty\") is False or res.get(\"services_confirmed\") is False", "            unconfirmed = res.get(\"group_empty\") is False", "test_integration"),
 ("an interrupt in the drain loses the evidence", "r110/driver.py", "            except KeyboardInterrupt:\n                self.ev.failures.append(\"drain: interrupted (SIGINT): the stops and the evidence follow\")\n", "", "test_driver"),
 # The final stops (0.1.0 preparation).
 ("finish: unconfirmed services pass", "r110/driver.py", "    for n, v in verdicts.items():\n        if not stop_confirmed(v):\n            out[n] = v\n    return out", "    return out", "test_driver"),
 ("finish: watching ended with stops unconfirmed", "r110/driver.py", "            self.ev.failures.append(f\"final stops not confirmed: {sorted(problems)}\")\n            return False", "            self.ev.failures.append(f\"final stops not confirmed: {sorted(problems)}\")", "test_integration"),
 ("finish: an empty listing after setup passes", "r110/driver.py", "    if setup_started and not started:\n        out[\"listing\"] = \"started.list is empty after setup\"", "    pass", "test_driver"),
 ("finish: no retry", "r110/driver.py", "FINAL_STOP_ROUNDS = 2  # retries", "FINAL_STOP_ROUNDS = 0  # retries", "test_driver"),
 ("protection: only the last 200 samples", "r110/driver.py", "        for x in samples[self._prot_n:]:", "        for x in samples[-200:]:", "test_driver"),
 # Review of #27.
 ("finish: guards not accounted for", "r110/driver.py", "                if name.startswith(\"guard\") and key not in load:", "                if False:", "test_driver"),
 ("finish: the sampler not confirmed", "r110/driver.py", "        if not stop_confirmed(sampler):\n            problems[\"sampler.json\"] = sampler", "        pass", "test_driver"),
 ("finish: stop_load not a dict", "r110/driver.py", "        if not isinstance(load, dict):\n            problems[\"stop_load\"] = f\"no result: {load!r}\"[:300]\n        elif \"error\" in load:", "        if \"error\" in load:", "test_driver"),
 ("samples: offset moved before parsing", "r110/remote.py", "        new = [json.loads(x) for x in out[:end].splitlines() if x.startswith(\"{\") and '\"target\"' in x]\n        self._sample_off += len(out[:end].encode())", "        self._sample_off += len(out[:end].encode())\n        new = [json.loads(x) for x in out[:end].splitlines() if x.startswith(\"{\") and '\"target\"' in x]", "test_integration"),
 # Plan v2: C1a and C1b.
 ("v2: C1a short refusal judged", "r110/judge.py", "    if (t_e - t_r) < v[\"c1a_min_refusal_s\"] * 1000:", "    if False:", "test_driver"),
 ("v2: C1a progress not required", "r110/judge.py", "        reasons.append(f\"at least {bound} of D1's records reclaimed during the refusal, {need:.0f} needed\")", "        pass", "test_driver"),
 ("v2: attribution ignored", "r110/judge.py", "    return parts[\"reclaimed\"] - parts[\"reconcile_deleted\"] - 3 * parts[\"node_capacity_refusals\"] \\\n        - 3 * parts.get(\"commit_queue_refusals\", 0), parts", "    return parts[\"reclaimed\"] - 0 * parts[\"node_capacity_refusals\"] \\\n        - 3 * parts.get(\"commit_queue_refusals\", 0), parts", "test_driver"),
 ("v2: a counter reset accepted", "r110/judge.py", "    if not covered(pts, t0, t1, iv, gap) or not _monotone(pts):", "    if not covered(pts, t0, t1, iv, gap):", "test_driver"),
 ("v2: C1b deadline ignored", "r110/judge.py", "    if t_q > deadline:", "    if False:", "test_driver"),
 ("v2: C1b lost retirements pass", "r110/judge.py", "    return verdict(\"C1b\", FAILED, [f\"{parts['reclaimed']} records reclaimed by the quiet point, {need} needed\"], **ev)", "    return verdict(\"C1b\", PASSED, [], **ev)", "test_driver"),
 ("v2: stage 5 before D1 quiet", "r110/driver.py", "        # Not quiet by the deadline: stage 5 cannot take a clean baseline.\n        return bool(quiet)", "        return True", "test_driver"),
 ("v2: C1a fails before D1 was due", "r110/judge.py", "    if t_d is None or t_e < t_d + v[\"d1_chain_s\"] * 1000:", "    if t_d is None:", "test_driver"),
 ("v2: subtractions inside only", "r110/judge.py", "             \"node_capacity_refusals\": _increase_outer(samples, \"gateway0\",", "             \"node_capacity_refusals\": _increase(samples, \"gateway0\",", "test_driver"),
 ("v2: C1b read at the quiet point", "r110/judge.py", "    bound, parts = d1_reclaimed_bound(samples, t_d, t_q + 2 * iv, v,", "    bound, parts = d1_reclaimed_bound(samples, t_d, t_q, v,", "test_driver"),
 ("v2: C1b unsampled violations ignored", "r110/judge.py", "    if unsampled:\n        return", "    if False:\n        return", "test_driver"),
 ("v2: C1a subtractions from the refusal only", "r110/judge.py", "    bound, parts = d1_reclaimed_bound(samples, t_r, t_e, v, sub_from=s4.get(\"d1_done_ms\"),", "    bound, parts = d1_reclaimed_bound(samples, t_r, t_e, v,", "test_driver"),
 ("v2: natural recovery ends the run", "r110/driver.py", "                tl[\"refusal_ended_by\"] = \"natural recovery\"\n                self.c.step_done(n)\n            return", "                tl[\"refusal_ended_by\"] = \"natural recovery\"\n                self.c.step_done(n)\n                return True\n            return", "test_driver"),
 # Plan v3: stage 7 after the background passes settled.
 ("v3: scrub without the settle", "r110/driver.py", "        settled = self.wait(\"7\", wait_end, lambda s: self.host_ms() >= tl7[\"settle_after_ms\"] and self._quiet(s)) \\\n            if self.clock.monotonic() < wait_end else False", "        settled = True", "test_driver"),
 ("v3: settle by time only", "r110/driver.py", "lambda s: self.host_ms() >= tl7[\"settle_after_ms\"] and self._quiet(s)", "lambda s: self.host_ms() >= tl7[\"settle_after_ms\"]", "test_driver"),
 ("v3: unexpected shards excused after the settle", "r110/judge.py", "        if \"settled_ms\" in s7 and s7[\"settled_ms\"] is None and isinstance(by, list)", "        if isinstance(by, list)", "test_driver"),
 ("v3: unbounded unexpected shards excused", "r110/judge.py", " and isinstance(pend, (int, float)) and by[4] <= pend:", ":", "test_driver"),
 ("v3: other classes excused", "r110/judge.py", "                and sum(by) == sc and sum(by) == by[4] and isinstance(pend", "                and sum(by) == sc and isinstance(pend", "test_driver"),
 ("teardown: removed with the evidence incomplete", "r110/remote.py", "        if not man[\"complete\"]:\n            out[\"kept\"]", "        if False:\n            out[\"kept\"]", "test_evidence"),
 ("teardown: saved copies not read again", "r110/remote.py", "        bad = evidence.verify_local(evidence_dir, man)", "        bad = []", "test_evidence"),
 ("teardown: the host not listed again", "r110/remote.py", "                bad = evidence.changed_since(man, evidence.inventory(\n", "                bad = [] and evidence.changed_since(man, evidence.inventory(\n", "test_evidence"),
 ("teardown: an unreachable host touched", "r110/remote.py", "        if not out[\"reach\"][\"ok\"]:", "        if False:", "test_evidence"),
 ("teardown: gone at a reboot taken as stopped", "r110/remote.py", "        if gone and boot.get(\"rebooted\") is not False:", "        if False:", "test_evidence"),
 ("evidence: a capped log is complete", "r110/evidence.py", "        if entry[\"capped\"]:", "        if False:", "test_evidence"),
 ("evidence: a failed file is complete", "r110/evidence.py", "    if man[\"errors\"]:\n        man[\"incomplete\"]", "    if False:\n        man[\"incomplete\"]", "test_evidence"),
 ("evidence: a copy not matching the host's sha256 takes its name", "r110/evidence.py", "        if got != want:", "        if False:", "test_evidence"),
 ("evidence: no deadline", "r110/evidence.py", "            if clock() >= end:", "            if False:", "test_evidence"),
 ("evidence: not resumed", "r110/evidence.py", "    if os.path.isfile(target) and sha256_file(target) == want:\n        return h, \"already saved\"", "    if False:\n        return h, \"already saved\"", "test_evidence"),
 ("evidence: earlier entries dropped", "r110/evidence.py", "    _carry(man, prev, listed, os.path.join(dest, \"private\", \"host\"))", "    pass", "test_evidence"),
 ("evidence: a gone file's saved copy not read again", "r110/evidence.py", "                ok = sha256_file(os.path.join(host_dir, _safe_rel(rel))) == f[\"saved_sha256\"]", "                ok = True", "test_evidence"),
 ("evidence: saved copies not compared", "r110/evidence.py", "            if sha256_file(p) != f[\"saved_sha256\"]:", "            if False:", "test_evidence"),
 ("evidence: entries gone from the host taken as changed", "r110/evidence.py", "    saved = {f[\"path\"]: f for f in man.get(\"files\", []) if \"host\" not in f}", "    saved = {f[\"path\"]: f for f in man.get(\"files\", [])}", "test_evidence"),
 ("evidence: links to directories not named", "r110/evidence.py", "            if os.path.islink(p):  # never followed", "            if False:  # never followed", "test_evidence"),
 ("cli: the collection limits ignored", "r110/driver.py", "cluster.collect_evidence(d, **collect_kw) if", "cluster.collect_evidence(d) if", "test_evidence"),
 ("finish: a boot not compared passes", "r110/driver.py", "            elif rebooted is None:", "            elif False:", "test_driver"),
 ("finish: gone without its cause", "r110/driver.py", "                    v[\"cause\"] = cause", "                    pass", "test_driver"),
 ("finish: evidence complete with writers running", "r110/driver.py", "\"complete\": man[\"complete\"] and stopped,", "\"complete\": man[\"complete\"],", "test_driver"),
 ("finish: the collection limits ignored", "r110/driver.py", "                         **self.collect_kw)", "                         deadline_s=COLLECT_S)", "test_driver"),
 ("teardown: the run directory removed first", "r110/remote.py", "        for d in (self.fdb_data, self.run_dir):", "        for d in (self.run_dir, self.fdb_data):", "test_evidence"),
 ("finish: collected before the stops", "r110/driver.py", "        stopped = self.final_stops() and all(", "        self._call(\"collect_evidence\", self.ev.dir)\n        stopped = self.final_stops() and all(", "test_driver"),
 ("finish: incomplete evidence passes", "r110/driver.py", "            if not man[\"complete\"]:\n                self.ev.failures.append", "            if False:\n                self.ev.failures.append", "test_driver"),
 # 0.2.0 campaign (docs/verification/0.2.0-r110-plan.md).
 ("0.2.0: a fourth main run", "r110/driver.py", "        if not 1 <= n <= CAMPAIGN_RUNS:", "        if False:", "test_campaign"),
 ("0.2.0: campaign approval unchecked", "r110/driver.py", "    elif campaign is not None:\n        check_campaign_approval(", "    elif False:\n        check_campaign_approval(", "test_campaign"),
 ("0.2.0: rerun record not required", "r110/driver.py", "    if run_n > 1:", "    if False:", "test_campaign"),
 ("0.2.0: last run interim", "r110/driver.py", "        if run_n == CAMPAIGN_RUNS:\n            raise", "        if False:\n            raise", "test_campaign"),
 ("0.2.0: interim after a final run", "r110/driver.py", "        if any(x[\"candidate\"] != \"interim\" for x in earlier):", "        if False:", "test_campaign"),
 ("0.2.0: a main run made twice", "r110/driver.py", "    if made:\n        raise NotApproved", "    if False:\n        raise NotApproved", "test_campaign"),
 ("0.2.0: previous run not required", "r110/driver.py", "        if r[\"previous_run_id\"] not in prev:", "        if False:", "test_campaign"),
 ("0.2.0: rerun record not compared", "r110/driver.py", "        if not isinstance(rec, dict) or any(rec.get(k) != r[k] for k in RERUN_FIELDS):", "        if False:", "test_campaign"),
 ("0.2.0: approval names any archive", "r110/driver.py", "    if a.get(\"archive_sha256\") != cfg[\"binary\"][\"archive_sha256\"]:", "    if False:", "test_campaign"),
 ("0.2.0: attempt not marked before contact", "r110/driver.py", "        self.ev.event(self.clock.wall_ms(), \"contact\")", "        pass", "test_campaign"),
 ("0.2.0: run without the preflight's boot IDs", "r110/driver.py", "        seed = preflight_boot_ids(a.evidence, cfg) if campaign and a.command == \"run\" else None", "        seed = None", "test_campaign"),
 ("0.2.0: seed not given to the cluster", "r110/driver.py", "        cluster.boot_seed = seed", "        pass", "test_campaign"),
 ("0.2.0: watchdog not seeded", "r110/watchdog.py", "        self.boot = dict(cfg.get(\"boot_ids\") or {})", "        self.boot = {}", "test_campaign"),
 ("0.2.0: archive not compared", "r110/remote.py", "        return {\"ok\": len(lines) == 2 and tuple(lines) == want,", "        return {\"ok\": True,", "test_campaign"),
 ("0.2.0: archive check not required", "r110/remote.py", "                + ([\"archive\"] if self.cfg[\"binary\"].get(\"archive_sha256\") else [])\n", "                + []\n", "test_campaign"),
 ("0.2.0: unrecorded p41 accepted", "r110/remote.py", "        return {\"ok\": now == by_host and not unrecorded,", "        return {\"ok\": now == by_host,", "test_campaign"),
 ("0.2.0: in flight after the settle passes", "r110/judge.py", "    if held.get(\"in_flight\", 0) > 0:", "    if False:", "test_campaign"),
 ("0.2.0: retained not capped", "r110/judge.py", "    if held.get(\"retained\", 0) > 0 and not (isinstance(pend, (int, float)) and held[\"retained\"] <= pend):", "    if False:", "test_campaign"),
 ("0.2.0: a group without classes passes", "r110/judge.py", "    if not isinstance(held, dict) or s7.get(\"scrub_groups_without_classes\") != []:", "    if not isinstance(held, dict):", "test_campaign"),
 ("0.2.0: groups without classes not recorded", "r110/remote.py", "            if not h:\n                self.last_scrub_unclassed.append(int(g))", "            if False:\n                self.last_scrub_unclassed.append(int(g))", "test_campaign"),
 ("0.2.0: C5 count rule kept", "r110/judge.py", "    if tl.get(\"campaign\") in AMENDED:\n        return _c5_campaign(", "    if False:\n        return _c5_campaign(", "test_campaign"),
 ("0.2.0: a finding beside errors hidden", "r110/judge.py", "    found = sum(by) if isinstance(by, list) else sc", "    found = sc", "test_campaign"),
 ("0.2.0: C5 incomplete passes", "r110/judge.py", "    if not vr.get(\"complete\") or mf is None or sc is None:\n        return verdict(\"C5\", INCONCLUSIVE, [\"the verification, the manifests or the scrub incomplete\"], **ev)", "    if False:\n        return verdict(\"C5\", INCONCLUSIVE, [\"the verification, the manifests or the scrub incomplete\"], **ev)", "test_campaign"),
 ("0.2.0: no classes passes", "r110/judge.py", "    if not isinstance(held, dict) or s7.get(", "    if isinstance(held, dict) and s7.get(", "test_campaign"),
 ("0.2.0: strict not judged", "r110/judge.py", "            if span and any(x != 1 for t, x in pts if span[0] <= t <= span[1]):", "            if False:", "test_campaign"),
 ("0.2.0: unproven writes not judged", "r110/judge.py", "        watch += [(n, \"arca_node_writes_unproven_total\") for n in nodes]", "        pass", "test_campaign"),
 ("0.2.0: unproven writes do not stop", "r110/driver.py", "            watch += ((\"arca_node_writes_unproven_total\", None),)", "            pass", "test_campaign"),
 ("0.2.0: fill without strict nodes", "r110/driver.py", "            if not ok:\n                return False\n        self._exe_hashes()", "            pass\n        self._exe_hashes()", "test_campaign"),
 ("0.2.0: queue refusals not subtracted", "r110/judge.py", "        - 3 * parts.get(\"commit_queue_refusals\", 0), parts", "        - 0, parts", "test_campaign"),
 ("0.2.0: queue-refused probes not added", "r110/judge.py", "            probe_puts = len(_attempts(records, \"5\", \"probe\", \"PUT\", t_s, t_j))", "            pass", "test_campaign"),
 ("0.2.0: data mount floor of other hosts", "r110/remote.py", " \\\n                    and (r[\"free_data\"] is None or r[\"free_data\"] >= 3 << 30)", "", "test_campaign"),
 ("0.2.0: retained of the load host only", "r110/remote.py", "        by_host = rec if per_host else", "        by_host = {self.host: rec} if False else", "test_campaign"),
 ("0.2.0: scrub stops at the first group without a result", "r110/remote.py", "            if not m:\n                self.last_scrub_unread.append(int(g))\n                continue", "            if not m:\n                return None", "test_driver"),
 ("0.2.0: a reboot not seen by the watchdog", "r110/watchdog.py", "                if self.boot.setdefault(host, boot) != boot:", "                if False:", "test_guard"),
 ("0.2.0 run 2: a failed system check not logged", "r110/watchdog.py", "                    self.log(event=\"system-fdb-check\", host=host, check=r[\"system_fdb_check\"])", "                    pass", "test_guard"),
 ("0.2.0 run 2: a failing diagnostic log delays the stop", "r110/watchdog.py", "                except OSError:\n                    pass\n\n            def need", "                except ZeroDivisionError:\n                    pass\n\n            def need", "test_guard"),
 ("0.2.0 run 2: a failed system check's output not kept", "r110/watchdog.py", "        if not ok:\n            out[\"system_fdb_check\"] = {", "        if False:\n            out[\"system_fdb_check\"] = {", "test_guard"),
 ("0.2.0 run 2: a timed-out system check not kept", "r110/watchdog.py", "            raise\n        ok = \"is available\" in r.stdout", "            out.pop(\"system_fdb_check\")\n            raise\n        ok = \"is available\" in r.stdout", "test_guard"),
 # F5 (0.2.1): the fill's live slots reserved before its PUTs start.
 ("F5 (0.2.1): the fill checks before it reserves", "r110/load.py", "live_cap=self.budget.limits[\"max_live\"] - headroom)", "live_cap=None) if self.budget.live_count() < self.budget.limits[\"max_live\"] - headroom else (_ for _ in ()).throw(budget_mod.LiveLimit(\"headroom kept\"))", "test_load"),
 ("F5 (0.2.1): the reservation not checked", "r110/budget.py", "            if self._live + 1 > min(cap, self.limits[\"max_live\"]):", "            if False:", "test_load"),
 ("F5 (0.2.1): a reserved attempt takes a slot of its own", "r110/load.py", "        own_slot = new_live and live is None", "        own_slot = new_live", "test_load"),
 ("F5 (0.2.1): a reserved slot given back between attempts", "r110/load.py", "                if own_slot:\n                    self.budget.live_release()", "                self.budget.live_release()", "test_load"),
 ("F5 (0.2.1): a reserved slot always given back", "r110/budget.py", "            if not may_exist:\n                self.budget.live_release()", "            self.budget.live_release()", "test_load"),
 ("F5 (0.2.1): an unknown fill PUT given back", "r110/load.py", "                    slot.settle(may_exist)", "                    slot.settle(False)", "test_load"),
 ("F5 (0.2.1): a handed-over request taken as not sent", "r110/load.py", "(result is None and not handed)", "result is None", "test_load"),
 ("F5 (0.2.1): skipped ticks ignored by the judge", "r110/judge.py", "    if res[\"outcome\"] != PASSED:\n        return res\n    if field in st:", "    if True:\n        return res\n    if field in st:", "test_driver"),
 ("F5 (0.2.1): an unread count taken as none skipped", "r110/judge.py", "    if n == 0:\n        return res", "    if not n:\n        return res", "test_driver"),
 ("F5 (0.2.1): a marked timeline without the count judged as 0.2.0's", "r110/judge.py", "    elif tl.get(\"skipped_ticks_recorded\"):", "    elif False:", "test_driver"),
 ("F5 (0.2.1): the timeline not marked", "r110/driver.py", "\"skipped_ticks_recorded\": True, ", "", "test_driver"),
 ("F5 (0.2.1): the hold's count unwritten after an error", "r110/driver.py", "        tl[\"hold_live_limit\"] = None  # unknown until the hold's result is read\n", "", "test_driver"),
 ("F5 (0.2.1): C1a without the hold's count", "r110/judge.py", "    return ticks_sent(_c1a(samples, records, tl, v, nodes), tl)", "    return _c1a(samples, records, tl, v, nodes)", "test_driver"),
 ("F5 (0.2.1): C3a without the probes' count", "r110/judge.py", "    return ticks_sent(_c3a(samples, records, tl, v, gateways), tl)", "    return _c3a(samples, records, tl, v, gateways)", "test_driver"),
 ("F5 (0.2.1): the hold's count not recorded", "r110/driver.py", "        tl[\"hold_live_limit\"] = live_limit(self.c.wait_step(n, deadline), \"hold\")", "        pass", "test_driver"),
 ("F5 (0.2.1): the probes' count not recorded", "r110/driver.py", "        tl[\"probe_live_limit\"] = live_limit(res, \"probe\")", "        pass", "test_driver"),
 # A1 (after-0.2.0): a lost baseline probe stops the run and never passes.
 ("A1: a probe exception not a stop", "r110/load.py", "                    self.budget.stop(\"load-error\", \"baseline-probe\")", "                    pass", "test_load"),
 ("A1: a run stop taken as the probe's normal end", "r110/load.py", "            return \"run-stopped\" if self.budget.stopped() else \"ended\"", "            return \"ended\"", "test_load"),
 ("A1: the probe's state not in the final status", "r110/load.py", "                                        \"baseline_probe\": load.probe_snapshot(),\n                                        \"stopped\"", "                                        \"stopped\"", "test_load"),
 ("A1: the judge ignores a lost probe", "r110/judge.py", " and not unwatched and not probe_lost:", " and not unwatched:", "test_driver"),
 ("A1: an unread probe state taken as kept", "r110/judge.py", "        return \"the baseline probe's state not read\"", "        return None", "test_driver"),
 ("A1: the driver does not read the probe's state", "r110/driver.py", "        st = self._call(\"load_status\")", "        st = {}", "test_integration"),
 ("A1: the timeline not marked", "r110/driver.py", " \"baseline_probe_recorded\": True,", "", "test_integration"),
 ("A1: the probe's start not recorded", "r110/driver.py", "        self.tl[\"3\"][\"baseline_probe_started\"] = True", "        pass", "test_integration"),
 # Review of #88: a stuck probe, probe gaps, the end after a stop.
 ("A1r: no probe watchdog", "r110/load.py", "        self._probe_watch()\n        return self.budget.stopped()", "        return self.budget.stopped()", "test_load"),
 ("A1r: the stall threshold doubled", "r110/load.py", "            if age <= PROBE_STALL_INTERVALS * st[\"interval\"]:", "            if age <= 2 * PROBE_STALL_INTERVALS * st[\"interval\"]:", "test_load"),
 ("A1r: a stuck probe's end overwritten", "r110/load.py", "                if st[\"state\"] == \"running\":\n                    start_tick()", "                if True:\n                    start_tick()", "test_load"),
 ("A1r: the load's end after a stop taken as ended", "r110/load.py", "            return \"run-stopped\" if self.budget.stopped() else \"ended\"", "            return \"ended\" if self._probe_end.is_set() else \"run-stopped\"", "test_load"),
 ("A1r: the end recorded before the stop", "r110/load.py", "                try:\n                    self.budget.stop(\"load-error\", \"baseline-probe\")\n                except Exception:  # noqa: BLE001 - the in-memory stop is set before the file\n                    pass\n                finally:\n                    end(", "                end(\"failed\")\n                try:\n                    self.budget.stop(\"load-error\", \"baseline-probe\")\n                except Exception:  # noqa: BLE001 - the in-memory stop is set before the file\n                    pass\n                finally:\n                    end(", "test_load"),
 # Re-review of #88: a slot kept for the probe; gaps on the monotonic clock.
 ("A1r2: no slot kept for the probe", "r110/budget.py", "            self._reserved = 1 if on and self.limits[\"concurrency\"] >= 2 else 0", "            self._reserved = 0", "test_load"),
 ("A1r2: the probe not given the kept slot", "r110/load.py", "reserved=stage == PROBE_STAGE)", "reserved=False)", "test_load"),
 ("A1r2: others take the kept slot", "r110/budget.py", "self._inflight - self._reserved_inflight < c - self._reserved", "self._inflight < c", "test_load"),
 ("A1r2: the kept slot never given back", "r110/load.py", "            finally:\n                self.budget.reserve_slot(False)", "            finally:\n                pass", "test_load"),
 ("A1r2: the end not a tick", "r110/load.py", "                    start_tick()\n                    st.update(state=state,", "                    st.update(state=state,", "test_load"),
 ("A1r2: the judge ignores the probe's gaps", "r110/judge.py", "    if gap > PROBE_MAX_GAP_INTERVALS * iv:", "    if False:", "test_driver"),
 ("A1r2: an unrecorded gap taken as kept", "r110/judge.py", "        return \"the baseline probe's interval or longest gap not recorded\"", "        return None", "test_driver"),
 ("A1r3: gaps measured from answers", "r110/load.py", "                with self._lock:\n                    start_tick()\n                try:", "                try:", "test_load"),
 # A2 (after-0.2.0): a churn cut short is never completed.
 ("A2: a LiveLimit taken as the schedule's end", "r110/load.py", "                    why = \"live-limit\"", "                    why = \"schedule-done\"", "test_load"),
 ("A2: completed by the deadline not reached", "r110/driver.py", "        self.tl[stage][\"completed\"] = ch[\"done\"] and not stopped", "        self.tl[stage][\"completed\"] = bool(r) and not r.get(\"deadline_reached\") and not stopped", "test_driver"),
 ("A2: an unknown end taken as done", "r110/driver.py", "    out[\"done\"] = bool(out[\"end_reason\"] == \"schedule-done\" and not out[\"error\"]", "    out[\"done\"] = bool(out[\"end_reason\"] in (\"schedule-done\", None) and not out[\"error\"]", "test_driver"),
 ("A2: a short schedule taken as done", "r110/driver.py", "                       and num(out[\"seconds\"]) and out[\"seconds\"] >= planned_seconds", "                       and num(out[\"seconds\"])", "test_driver"),
 ("A2r: no iteration floor", "r110/driver.py", "and out[\"iterations\"] >= out[\"min_iterations\"])", "and out[\"iterations\"] > 0)", "test_driver"),
 ("A2: the live limit not a stop", "r110/driver.py", "            self._stop(stage, \"live-limit\", iterations=ch[\"iterations\"], seconds=ch[\"seconds\"])\n            stopped = True", "            pass", "test_driver"),
 ("A2: the judge ignores the churn's end", "r110/judge.py", "    if not tl.get(\"churn_end_recorded\"):\n        return None", "    if True:\n        return None", "test_driver"),
 ("A2: a missing churn record taken as done", "r110/judge.py", "        return \"the churn's end not recorded\"", "        return None", "test_driver"),
 ("A2: the timeline not marked", "r110/driver.py", "                   \"churn_end_recorded\": True,\n", "", "test_driver"),
 # Review of #89: the churn's schedule and its iteration floor.
 ("A2r: the floor lowered", "r110/judge.py", "CHURN_MIN_FRACTION = fractions.Fraction(9, 10)", "CHURN_MIN_FRACTION = fractions.Fraction(1, 2)", "test_driver"),
 ("A2r: the churn paced after each iteration", "r110/load.py", "                wait = t0 + i / rate - self.clock.monotonic()", "                wait = 1.0 / rate", "test_load"),
 ("A2r: the judge trusts done without the floor", "r110/judge.py", "    if not isinstance(it, int) or isinstance(it, bool) or it < need:", "    if False:", "test_driver"),
 ("A2r2: the judge takes the recorded floor", "r110/judge.py", "    it, need = ch.get(\"iterations\"), churn_floor(ch.get(\"planned_seconds\"), ch.get(\"rate\"))", "    it, need = ch.get(\"iterations\"), ch.get(\"min_iterations\")", "test_driver"),
 ("A2r2: the floor in binary floats", "r110/judge.py", "    return fractions.Fraction(x) if isinstance(x, int) else fractions.Fraction(repr(x))", "    return fractions.Fraction(x)", "test_driver"),
 ("A2r2: the floor rounded down", "r110/judge.py", "    return max(1, -(-n.numerator // n.denominator))", "    return max(1, n.numerator // n.denominator)", "test_driver"),
 # Re-review of #89: finite values only; the churn's plan against the run's.
 ("A2r3: no finite guard in the floor", "r110/judge.py", "    if isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x):", "    if isinstance(x, bool) or not isinstance(x, (int, float)):", "test_driver"),
 ("A2r3: no finite guard in the driver", "r110/driver.py", "and not isinstance(v, bool) and math.isfinite(v)  # noqa: E731", "and not isinstance(v, bool)  # noqa: E731", "test_driver"),
 ("A2r3: a missing run plan taken as matching", "r110/judge.py", "        return \"the run's planned churn not recorded\"", "        return None", "test_driver"),
 ("A2r3: the judge ignores the run's plan", "r110/judge.py", "    if (_exact(ch.get(\"planned_seconds\")), _exact(ch.get(\"rate\"))) != (_exact(plan[\"seconds\"]),", "    if False and (_exact(ch.get(\"planned_seconds\")), _exact(ch.get(\"rate\"))) != (_exact(plan[\"seconds\"]),", "test_driver"),
 ("A2r3: the driver ignores the configuration", "r110/driver.py", "        if (churn[\"seconds\"], churn[\"rate\"]) != (plan.get(\"seconds\"), plan.get(\"rate\")):", "        if False:", "test_driver"),
 ("A2r3: the run's plan not recorded", "r110/driver.py", "\"churn_planned\": {\"seconds\": cfg[\"settings\"][\"churn_seconds\"],", "\"churn_planned\": {\"seconds\": None,", "test_driver"),
 # CI of #89: the probe's token taken by the churn on its fixed schedule.
 ("A2r4: no token priority for the probe", "r110/budget.py", " and (reserved or not self._reserved_token_waiting):", ":", "test_load"),
 # The third campaign (r110-next-plan.md T1, T2, T6). Two second layers are left
 # out: the four-run count and M2 taking S3's slot each refuse the fifth
 # run the other refuses.
 ('T1: a second run ID for the same run', 'r110/campaign.py', '        raise Refused(f"run {lb} took its slot as {by[lb]}: a new run ID adds none")', '        pass', 'test_c3'),
 ('T1: S1 without a Complete M', 'r110/campaign.py', '        if m is None or verdict(entries, m) != COMPLETE:\n            raise Refused("S1 needs', '        if m is None:\n            raise Refused("S1 needs', 'test_c3'),
 ('T1: M2 after a Complete M1', 'r110/campaign.py', '        if verdict(entries, by["m1"]) == COMPLETE:', '        if False:', 'test_c3'),
 ('T1: a run repeated', 'r110/campaign.py', '        if "run" in rs[run_id]["commands"]:', '        if False:', 'test_c3'),
 ('T1: a broken chain read', 'r110/campaign.py', '        if not isinstance(e, dict) or e.get("seq") != n or e.get("prev") != prev:', '        if not isinstance(e, dict):', 'test_c3'),
 ('T1: a torn ledger read', 'r110/campaign.py', '    if not data.endswith(b"\\n"):', '    if False:', 'test_c3'),
 ('T1: evidence outside the ledger ignored', 'r110/campaign.py', '            if label(rid) is not None and rid not in known_ids:', '            if False:', 'test_c3'),
 ('T1: a changed result taken as Complete', 'r110/campaign.py', '    if _sha(raw) != v.get("result_sha256") or', '    if False or', 'test_c3'),
 ('T1: pins not compared across runs', 'r110/campaign.py', '            if was != now:\n', '            if False:\n', 'test_c3'),
 ("T1: the rerun record not compared", "r110/campaign.py", "            if not isinstance(rec, dict) or any(rec.get(x) != r[x] for x in RERUN_FIELDS):", "            if False:", "test_c3"),
 ('T1: no slot taken before the first contact', 'r110/driver.py', '            claimed = c3.claim(cfg, a.command, approval, tools["tree"], approval_sha, now.isoformat(), a.evidence)', '            claimed = {}', 'test_c3'),
 ("T1: M judged Passed", "r110/judge.py", "        outcome = M_COMPLETE", "        outcome = PASSED", "test_c3"),
 ("T1: a missing measurement still Complete", "r110/judge.py", "    elif stop or missing or findings:", "    elif stop or findings:", "test_c3"),
 ('T2: S values not by their formula', 'r110/campaign.py', '            if not _num(s.get(name)) or s.get(name) != want[name]:', '            if False:', 'test_c3'),
 ('T2: a value clamped to its ceiling', 'r110/campaign.py', '        if out[k] > sc["s_ceilings"][k]:', '        if False:', 'test_c3'),
 ("T2: the band of R_b not checked", "r110/campaign.py", "    if not lo <= r_b <= hi:", "    if False:", "test_c3"),
 ("T2: S values rounded up", "r110/campaign.py", "        out[k] = v.numerator // v.denominator", "        out[k] = -(-v.numerator // v.denominator)", "test_c3"),
 ('T2: live set above 2 x L0', 'r110/campaign.py', '    if lim["max_live"] > live_max:', '    if False:', 'test_c3'),
 ("T2: the layout not pinned", "r110/campaign.py", "        if not _num(got) or got != v:", "        if not _num(got):", "test_c3"),
 ('T2: shard bytes not stated', 'r110/campaign.py', '    if j.get("shard_bytes_per_object") != want_j["shard_bytes_per_object"]:', '    if False:', 'test_c3'),
 ("T2: shard bytes without the alignment of the coder", "r110/judge.py", "    return (k + m) * (-(-shard // a) * a)", "    return (k + m) * shard", "test_c3"),
 ("T2: the load bounded by the 0.2.0 limits", "r110/load.py", "    ceil = budget_mod.CEILINGS[args.campaign]", "    ceil = budget_mod.DEFAULTS", "test_c3"),
 ("T2: the guard's run time not the campaign's", 'r110/guard.py', '    return budget.CEILINGS[args.campaign]["run_seconds"]', '    return 7.5 * 3600', 'test_c3'),
 ("T6: the approval's tools not compared", 'r110/campaign.py', '    if not isinstance(tools_tree, str) or a.get("tools_sha256") != tools_tree:', '    if False:', 'test_c3'),
 ('T6: a changed file sent', 'r110/remote.py', '            if pin is not None and pin["files"].get(f) != sent[f]:', '            if False:', 'test_c3'),
 ("T6: the copies on the host not read back", "r110/remote.py", "        ok = there == sent", "        ok = True", "test_c3"),
 ('T6: unverified tools let the run go on', 'r110/driver.py', '            if not (isinstance(self.tl["tools"], dict) and self.tl["tools"].get("verified")):', '            if False:', 'test_c3'),
 # T3, T4, T5: per-process samples by identity, the free-space floors.
 ('T3: the start time not checked', 'r110/sampler.py', '        if rest[19] != str(start):', '        if False:', 'test_c3_hosts'),
 ('T3: the command line not checked', 'r110/sampler.py', '            if not _in_order(t.get("expect") or [], cmd):', '            if False:', 'test_c3_hosts'),
 ('T3: a changed command line sampled', 'r110/sampler.py', '        elif cmd != self.cmdline:', '        elif False:', 'test_c3_hosts'),
 ('T3: the expected words in any order', 'r110/sampler.py', '    return bool(words) and all(any(w == c for c in it) for w in words)', '    return all(w in cmd for w in words)', 'test_c3_hosts'),
 ('T3: no measurement targets', 'r110/remote.py', '            t += self.measurement_targets()', '            pass', 'test_c3_hosts'),
 ('T4: the per cent floor dropped', 'r110/common.py', '        floor = max(floor, math.ceil(total * pct / 100))', '        pass', 'test_c3_hosts'),
 ('T4: the guard by GiB only', 'r110/guard.py', '    return free(args.data_dir) < common.free_floor(total(args.data_dir) if pct else 0, args.min_free_gib, pct)', '    return free(args.data_dir) < args.min_free_gib * GIB', 'test_c3_hosts'),
 ('T4: host tools take a looser floor', 'r110/guard.py', '    if floor and (args.min_free_gib < floor[0] or args.min_free_pct < floor[1]):', '    if False:', 'test_c3_hosts'),
 ('T4: the watchdog data floor off', 'r110/watchdog.py', '                    if r["free_data"] < floor:', '                    if False:', 'test_c3_hosts'),
 ('T4: the operator file systems unwatched', 'r110/watchdog.py', '        out += self.local()', '        out += []', 'test_c3_hosts'),
 ('T4: the preflight without the cap', 'r110/remote.py', '        need = self.cfg["stop_rules"]["max_test_dir_bytes"] + floor', '        need = floor', 'test_c3_hosts'),
 ('T4: the evidence root without its floor', 'r110/remote.py', '            paths.append(("evidence", self.evidence_root, c3.evidence_min_free(self.cfg["run_id"])))', '            paths.append(("evidence", self.evidence_root, 0))', 'test_c3_hosts'),
 ('T4: a looser configured floor', 'r110/campaign.py', 'FREE_FLOOR_PCT <= g["min_free_pct"] <= 100', '0 <= g["min_free_pct"] <= 100', 'test_c3_hosts'),
 ('T5: the watchdog root floor off', 'r110/watchdog.py', '                    if r["free_root"] < floor:', '                    if False:', 'test_c3_hosts'),
 ('T5: the preflight root floor off', 'r110/remote.py', '                ok = r["free_root"] >= floor', '                ok = True', 'test_c3_hosts'),
 ('T5: a looser configured root floor', 'r110/campaign.py', '        if not (_real(sr.get(name)) and low <= sr[name] <= 100):', '        if not (_real(sr.get(name)) and 0 <= sr[name] <= 100):', 'test_c3_hosts'),
 # T8: the churn's windows, PUT and DELETE apart, from the ledger.
 ('T8: a short window accepted', 'r110/judge.py', '        short = [i for i, c in enumerate(counts[op]) if c < per]', '        short = []', 'test_c3_churn'),
 ('T8: DELETE intents not judged', 'r110/judge.py', '    for op in ("PUT", "DELETE"):\n        total = sum(counts[op])', '    for op in ("PUT",):\n        total = sum(counts[op])', 'test_c3_churn'),
 ('T8: windows closed at their end', 'r110/judge.py', '        i = (t - start) // win', '        i = (t - start - 1) // win', 'test_c3_churn'),
 ('T8: retries counted as intents', 'r110/judge.py', 'or r.get("kind") != "op" or r.get("attempt") != 1 \\', 'or r.get("kind") not in ("op", "retry") \\', 'test_c3_churn'),
 ('T8: an operation counted twice', 'r110/judge.py', '                or r.get("op") not in counts or r.get("op_id") in seen:', '                or r.get("op") not in counts:', 'test_c3_churn'),
 ('T8: a moved wall clock ignored', 'r110/judge.py', '    if abs((end_w - start) - mono * 1000) > CHURN_CLOCK_TOLERANCE_MS:', '    if False:', 'test_c3_churn'),
 ('T8: the plan not compared', 'r110/judge.py', '    if (_exact(ch.get("planned_seconds")), _exact(ch.get("rate"))) != (_exact(plan.get("seconds")),\n                                                                        _exact(plan.get("rate"))):\n        out["reasons"].append(f"the churn\'s plan', '    if False:\n        out["reasons"].append(f"the churn\'s plan', 'test_c3_churn'),
 ('T8: C3b without the windows', 'r110/judge.py', '    if est:\n        res["evidence"]["churn_established"] = False', '    if False:\n        res["evidence"]["churn_established"] = False', 'test_c3_churn'),
 ('T8: C4 without the windows', 'r110/judge.py', '    if churn_not_established(records, tl):\n        return verdict("C4"', '    if False:\n        return verdict("C4"', 'test_c3_churn'),
 ('T8: stage 6 completed without the windows', 'r110/driver.py', '            if not ch["windows"]["established"]:\n                self.tl[stage]["completed"] = False', '            if False:\n                self.tl[stage]["completed"] = False', 'test_c3_churn'),
 ('T8: the windows not required', 'r110/driver.py', '                self.tl["churn_windows_required"] = True', '                pass', 'test_c3_churn'),
 # Review of #103.
 ('T8r: a failed ratio masked by establishment', 'r110/judge.py', '    res = _c3b(samples, records, tl, v, gateways)\n    est = churn_not_established(records, tl)\n    if est:', '    est = churn_not_established(records, tl)\n    if est:\n        return verdict("C3b", INCONCLUSIVE, [est])\n    res = _c3b(samples, records, tl, v, gateways)\n    if est:', 'test_c3_churn'),
 ('T8r: the plan 5,400 s at 5/s not required', 'r110/judge.py', '    if tl.get("churn_windows_required") and stage == "6" and (', '    if False and (', 'test_c3_churn'),
 ('T8r: no lower bound of the windows', 'r110/judge.py', '        if 0 <= i < n:\n            counts[r["op"]][int(i)] += 1', '        if i < n:\n            counts[r["op"]][int(i)] += 1', 'test_c3_churn'),
 ('T8r: the end boundary in the last window', 'r110/judge.py', '        if 0 <= i < n:\n            counts[r["op"]][int(i)] += 1', '        if 0 <= i <= n:\n            counts[r["op"]][int(min(i, n - 1))] += 1', 'test_c3_churn'),
 ('T8r: unacknowledged PUTs not attributed', 'r110/judge.py', '        i for i, c in enumerate(counts["DELETE"]) if c < per <= c + put_not_acked[i]]', '        i for i, c in enumerate(counts["DELETE"]) if False]', 'test_c3_churn'),
 ("T8r: the load's skip reason lost", 'r110/load.py', 'skipped["put-not-acknowledged" if put != "ack" else "at-min-live"][w] += 1', 'skipped["at-min-live"][w] += 1', 'test_c3_churn'),
 # Review of #102.
 ('T4r: a relative evidence root walked for ever', 'r110/remote.py', '            q = os.path.abspath(p)\n            while not os.path.exists(q) and os.path.dirname(q) != q:', '            q = p\n            while not os.path.exists(q):', 'test_c3_hosts'),
 ('T5r: HOST_A and HOST_B not required', 'r110/campaign.py', '    if not {roles["HOST_A"], roles["HOST_B"]} <= set(cfg.get("system_fdb_hosts") or []):', '    if False:', 'test_c3_hosts'),
 ('T5r: detection not compared with the configuration', 'r110/remote.py', '        return {"ok": found == listed,', '        return {"ok": True,', 'test_c3_hosts'),
 ('T5r: detection not required', 'r110/remote.py', '                + (["local_space"] + [f"system_fdb_detected {h}" for h in hosts]', '                + (["local_space"] + []', 'test_c3_hosts'),
 ('T5r: fdbmonitor not detected', 'r110/remote.py', '    if name == "fdbmonitor" or (name == "fdbserver"', '    if (name == "fdbserver"', 'test_c3_hosts'),
 ('T5r2: a joined --cluster-file= not detected', 'r110/remote.py', 'any("/etc/foundationdb/" in w for w in words)', 'any(w.startswith("/etc/foundationdb/") for w in words)', 'test_c3_hosts'),
 ('T5r2: an unreadable /etc/foundationdb taken as absent', 'r110/remote.py', '    except OSError as e:  # not readable (a permission): not determined\n        print(json.dumps({"error": str(e)})); sys.exit(1)', '    except OSError as e:  # not readable (a permission): not determined\n        pass', 'test_c3_hosts'),
 # Review of #101.
 ('T1r: a missing ledger read as empty', 'r110/campaign.py', '        raise Refused(f"no attempt ledger at {path}: it is created once (`driver.py init-ledger`), never by a "\n                      "run") from None', '        return [], []', 'test_c3'),
 ('T1r: init over an existing ledger', 'r110/campaign.py', '        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)', '        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)', 'test_c3'),
 ("T1r: the approval's anchor not checked", 'r110/campaign.py', '        check_anchor(entries, shas, approval.get("ledger_anchor"), rid, slot, approval.get("campaign_slot"))', '        pass', 'test_c3'),
 ("T1r: the anchor's line not compared", 'r110/campaign.py', '    if a["seq"] > len(shas) or shas[a["seq"] - 1] != a["sha256"]:', '    if a["seq"] > len(shas):', 'test_c3'),
 # CAP1 took S2's slot: no S2 or S3 at all (the two entries of S's reruns,
 # "another S after a Passed one" and "an S without a recorded verdict
 # passed over", went with the reruns).
 ('T1r: an S2 or S3 taken', 'r110/campaign.py', '    elif lb in ("s2", "s3"):\n        raise Refused', '    elif False:\n        raise Refused', 'test_c3'),
 ("T1r: a closed run's later result ignored", 'r110/campaign.py', '        return v.get("outcome") if not os.path.exists(p) and', '        return v.get("outcome") if True and', 'test_c3'),
 ('T1r: an M after an S', 'r110/campaign.py', '        if any(x in by for x in ("s1", "s2", "s3")):\n            raise Refused("no M after', '        if False:\n            raise Refused("no M after', 'test_c3'),
 ('T1r: the line not synced', 'r110/campaign.py', '            raise OSError("short write")\n        os.fsync(fd)', '            raise OSError("short write")', 'test_c3'),
 ('T1r: the directory not synced', 'r110/campaign.py', '    common.fsync_dir(os.path.dirname(path))\n\n\ndef check_anchor', '\n\ndef check_anchor', 'test_c3'),
 ('T1r: no lock', 'r110/campaign.py', '        fcntl.flock(fd, fcntl.LOCK_EX)\n        yield', '        yield', 'test_c3'),
 ('T1r: float settings taken', 'r110/campaign.py', '    return type(v) is int', '    return isinstance(v, (int, float)) and not isinstance(v, bool)', 'test_c3'),
 ('T1r: S without its churn windows', 'r110/campaign.py', '        if s.get("churn_window_s") != CHURN_WINDOW_S or not _num(s.get("churn_window_s")):', '        if False:', 'test_c3'),
 ('T1r: an S passed without the windows', 'r110/judge.py', '    if overall == PASSED and unwindowed:', '    if False:', 'test_c3'),
 ("T1r: the churn's keys ignored", 'r110/load.py', '                        k = s["keys"][i]', '                        k = f"{prefix}{i:06d}"', 'test_c3'),
 ('T1r: M deletes before the 2 x 10^4 point', 'r110/driver.py', '        self._point("4", "2", s["m_fill1"] + 1 + s["m_fill2"])', '        self._point("4", "2", s["m_fill1"] + 1 + s["m_fill2"] - s["m_delete"])', 'test_c3'),
 # Re-review of #101 (a line number is also never written twice: O_EXCL,
 # a second layer behind the sidecar check, not listed).
 ('T1r2: the sidecar not checked', 'r110/campaign.py', '    if heads:\n        _check_heads(path, shas)\n', '    if False:\n        _check_heads(path, shas)\n', 'test_c3'),
 ('T1r2: a first contact not at the head', 'r110/campaign.py', '        if a["seq"] != len(shas):', '        if False:', 'test_c3'),
 ("T1r2: the approval's slot not compared", 'r110/campaign.py', '        if approved_slot != slot:', '        if False:', 'test_c3'),
 ("T1r2: a later contact after other runs' lines", 'r110/campaign.py', '    if later:\n        raise Refused(f"the attempt ledger has {len(later)} line(s) of other runs after the approval\'s anchor: "\n                      "a new approval names the head")\n    if entries[-1].get("run_id") != run_id:', '    if False:', 'test_c3'),
 ('T1r2: close takes a result the driver did not record', 'r110/campaign.py', '        if os.path.lexists(p):\n            raise Refused(f"{p} exists without', '        if False:\n            raise Refused(f"{p} exists without', 'test_c3'),
 ('T1r2: no campaign_slot in the approval', 'r110/campaign.py', '    if type(a.get("campaign_slot")) is not int or not 1 <= a["campaign_slot"] <= top:', '    if False:', 'test_c3'),
 ('T1r2: the evidence root from the command line', 'r110/driver.py', '        if a.evidence and os.path.abspath(a.evidence) != cfg["evidence_root"]:', '        if False:', 'test_c3'),
 ('T1r2: no ledger head with the evidence', 'r110/driver.py', '        ev.save("ledger-head.json", claimed["ledger_head"])', '        pass', 'test_c3'),
 # Third review of #101: the orphan sidecar's repair.
 ('T1r3: an orphan of another number or a held line removed', 'r110/campaign.py', '        if not isinstance(rec, dict) or rec.get("seq") != len(shas) + 1 or rec.get("sha256") in shas:', '        if False:', 'test_c3'),
 ('T1r3: a repair beside a line that differs from its sidecar', 'r110/campaign.py', '            if not isinstance(rec, dict) or rec.get("sha256") != sha:\n                raise Refused(f"line {n} differs from its sidecar: no repair")', '            if False:\n                raise Refused(f"line {n} differs from its sidecar: no repair")', 'test_c3'),
 ('T1r3: more than the one orphan removed', 'r110/campaign.py', '        if names != want + [orphan]:', '        if orphan not in names:', 'test_c3'),
 # Candidate H, E1-E4 evidence, and the campaign's own guards (the window
 # entries above now run test_c3_binary, whose tests kill them).
 ("c3: a limit above the campaign's (its own check)", 'r110/campaign.py', '        if name not in ceil or not budget.valid_limit(v) or v > ceil[name]:', '        if name not in ceil or not budget.valid_limit(v):', 'test_c3_binary'),
 ("H: the record's sha256 not compared", 'r110/remote.py', '        if sha != self.cfg["binary"]["record_sha256"]:', '        if False:', 'test_c3_binary'),
 ("H: the record's content not checked", 'r110/remote.py', '        return {"ok": not problems, "problems": problems, "record_sha256": sha,', '        return {"ok": True, "problems": problems, "record_sha256": sha,', 'test_c3_binary'),
 ('H: a published record accepted', 'r110/candidate.py', '    if rec.get("published") is not False:', '    if False:', 'test_c3_binary'),
 ("H: the record's kind not checked", 'r110/candidate.py', '    if rec.get("kind") != KIND:', '    if False:', 'test_c3_binary'),
 ("H: the approval's binary not compared", 'r110/campaign.py', '        if a.get("binary") != want:', '        if False:', 'test_c3_binary'),
 ('H: M and S on another binary', 'r110/campaign.py', '        for item, now in (("archive", cfg_archive), ("tools", tools_tree), ("binary", cfg_binary)):', '        for item, now in (("archive", cfg_archive), ("tools", tools_tree)):', 'test_c3_binary'),
 ('H: no build record check at the preflight', 'r110/remote.py', '                + (["build_record"] if self.cfg["binary"].get("kind") == candidate.KIND else []))', '                + [])', 'test_c3_binary'),
 ('H: labelled as a release', 'r110/candidate.py', '        return f"{LABEL}, commit {binary.get(\'commit\', \'\')[:12]}; not the published 0.2.1"', '        return "arca-lake 0.2.1"', 'test_c3_binary'),
 ('H: an archive accepted for the candidate', 'r110/driver.py', '        if "archive_sha256" in cfg["binary"]:', '        if False:', 'test_c3_binary'),
 ('E1-E4: the fence counters not sampled', 'r110/remote.py', '            node_fams = node_fams + list(FENCE_FAMILIES["node"])', '            pass', 'test_c3_binary'),
 ('c3: the window without the collection', 'r110/driver.py', '+ (collect_kw.get("deadline_s", COLLECT_S) if third else 0)', '+ 0', 'test_c3_binary'),
 # Review of #104: candidate H's build guards and the binary at the run (the
 # last entry needs /proc: checked on Linux (HOST_B), not run by CI).
 ('H: built over an existing binary', 'r110/candidate.py', '    if pre["existing"]:', '    if False:', 'test_c3_binary'),
 ('H: built while the campaign is live on the host', 'r110/candidate.py', '    if pre["campaign_dirs"] or pre["campaign_procs"]:', '    if False:', 'test_c3_binary'),
 ('H: built while the ledger shows a run under way', 'r110/candidate.py', '    busy = ledger_busy(cfg)\n    if busy:', '    busy = ledger_busy(cfg)\n    if False:', 'test_c3_binary'),
 ('H: built beside a live watchdog', 'r110/candidate.py', '    if wd:', '    if False:', 'test_c3_binary'),
 ('H: a cargo configuration ignored', 'r110/candidate.py', '    if pre["cargo_configs"]:', '    if False:', 'test_c3_binary'),
 ("H: the copied source's cargo configuration ignored", 'r110/candidate.py', '    if again["cargo_configs"]:', '    if False:', 'test_c3_binary'),
 ('H: the build inherits the environment', 'r110/candidate.py', '    run(f"cd {Q(d)}/src && env -i HOME=\\"$HOME\\" PATH=\\"$HOME/.cargo/bin:/usr/bin:/bin\\" CARGO_INCREMENTAL=0 "', '    run(f"cd {Q(d)}/src && HOME=\\"$HOME\\" PATH=\\"$HOME/.cargo/bin:/usr/bin:/bin\\" CARGO_INCREMENTAL=0 "', 'test_c3_binary'),
 ('H: a commit not on main built', 'r110/candidate.py', '    main_sha = main(sha) if main else on_main(repo, sha)', '    main_sha = "unchecked"', 'test_c3_binary'),
 ('H: ancestry not checked', 'r110/candidate.py', '    if r.returncode != 0:\n        raise RuntimeError(f"{sha} is not origin/main', '    if False:\n        raise RuntimeError(f"{sha} is not origin/main', 'test_c3_binary'),
 ('H: a binary path not named by the commit (build)', 'r110/candidate.py', '    if os.path.basename(binary) != f"arca-lake-{sha}":', '    if False:', 'test_c3_binary'),
 ('H: a binary path not named by the commit (config)', 'r110/driver.py', '        if os.path.basename(cfg["remote"]["binary_path"]) != f"arca-lake-{cfg[\'binary\'].get(\'commit\')}":', '        if False:', 'test_c3_binary'),
 ("H: a configured build's record accepted", 'r110/candidate.py', '    if rec.get("cargo_configs") != []:', '    if False:', 'test_c3_binary'),
 ("binary: the services' binaries not judged", 'r110/judge.py', '    bad = sorted(n for n, h in exe.items() if n in ours and h != want)', '    bad = []', 'test_c3_binary'),
 ('binary: the file at the end not judged', 'r110/judge.py', '    if not isinstance(end, dict) or end.get("sha256") != want:', '    if False:', 'test_c3_binary'),
 ('binary: Passed with another binary', 'r110/judge.py', '    if overall == PASSED and bin_bad:', '    if False:', 'test_c3_binary'),
 ('binary: the exe read without the start time (Linux only)', 'r110/remote.py', '        if start != rec["start"]:', '        if False:', 'test_c3_binary'),
 # Re-review of #104 (the first two need /proc: checked on Linux (HOST_B),
 # not run by CI).
 ('H: the precheck takes itself for the campaign', 'r110/candidate.py', '    if not pid.isdigit() or int(pid) in mine:', '    if not pid.isdigit():', 'test_c3_binary'),
 ('H: another CARGO_HOME accepted', 'r110/candidate.py', 'if set_home and os.path.abspath(set_home) != default_home:', 'if False:', 'test_c3_binary'),
 ('H: the precheck for a fixed campaign', 'r110/candidate.py', '    camp = c3.campaign_of(cfg["run_id"]) or c3.CAMPAIGN', '    camp = c3.CAMPAIGN', 'test_c3_binary'),
 ("H: another campaign's directories taken for this one's", 'r110/candidate.py', 'glob.glob(os.path.join(mount, campaign + "-*"))', 'glob.glob(os.path.join(mount, "r110-c*"))', 'test_c3_binary'),
 ("H: this campaign's run directories not seen", 'r110/candidate.py', 'glob.glob(os.path.join(mount, campaign + "-*"))', 'glob.glob(os.path.join(mount, "r110-c3-*"))', 'test_c3_binary'),
 ("H: another campaign's live process not seen", 'r110/candidate.py', 'if argv and (re.search(r"r110-(c[0-9]+|l)-", text) or', 'if argv and ("r110-c5-" in text or', 'test_c3_binary'),
 ('binary: a missing service taken as shown', 'r110/judge.py', '    if unknown:\n        return f"services\' binaries not read: {unknown}"', '    if False:\n        return f"services\' binaries not read: {unknown}"', 'test_c3_binary'),
 ('binary: the expected services not required', 'r110/judge.py', '    if not ours or other is None:', '    if False:', 'test_c3_binary'),
 # R_b's derivation from M (§15 "R_b derivation fixed").
 ('R_b: one record more (the off-by-one)', 'r110/campaign.py', '        cands.append({"node": n, "r_b": r0 + q.numerator // q.denominator + 1,', '        cands.append({"node": n, "r_b": r0 + q.numerator // q.denominator + 2,', 'test_c3_rb'),
 ('R_b: one record fewer', 'r110/campaign.py', '        cands.append({"node": n, "r_b": r0 + q.numerator // q.denominator + 1,', '        cands.append({"node": n, "r_b": r0 + q.numerator // q.denominator,', 'test_c3_rb'),
 ('R_b: rounded up', 'r110/campaign.py', '        cands.append({"node": n, "r_b": r0 + q.numerator // q.denominator + 1,', '        cands.append({"node": n, "r_b": r0 - (-q.numerator // q.denominator) + 1,', 'test_c3_rb'),
 ("R_b: the write's need left out", 'r110/campaign.py', '        q = F(h0 - needed) / c_r', '        q = F(h0) / c_r', 'test_c3_rb'),
 ("R_b: RECORD_OVERHEAD not the product's", 'r110/campaign.py', 'RECORD_OVERHEAD = 8 << 10', 'RECORD_OVERHEAD = 4 << 10', 'test_c3_rb'),
 ("R_b: the delete slack not the product's", 'r110/campaign.py', 'DELETE_SLACK_RECORDS = 1024', 'DELETE_SLACK_RECORDS = 512', 'test_c3_rb'),
 ("R_b: the reserve rule not the product's", 'r110/campaign.py', '    return min(max(2 * segment_max + (64 << 20), allotment // 50), allotment // 4)', '    return max(2 * segment_max + (64 << 20), allotment // 50)', 'test_c3_rb'),
 ('R_b: available taken as headroom (the reserves not subtracted)', 'r110/campaign.py', '                                        "headroom": avail - reserved,', '                                        "headroom": avail,', 'test_c3_rb'),
 ('R_b: the reserved metric not checked against the product', 'r110/campaign.py', '            if reserved != want:', '            if False:', 'test_c3_rb'),
 ('R_b: the least busy node', 'r110/campaign.py', '    top = max(per[n]["2"]["records"] for n in nodes)', '    top = min(per[n]["2"]["records"] for n in nodes)', 'test_c3_rb'),
 ('R_b: the larger R_b of a tie', 'r110/campaign.py', '    pick = min(cands, key=lambda c: c["r_b"])', '    pick = max(cands, key=lambda c: c["r_b"])', 'test_c3_rb'),
 ('R_b: linearity not checked', 'r110/campaign.py', '        if off > tol:\n            raise Underived(f"{n}: the 10^4 point', '        if False:\n            raise Underived(f"{n}: the 10^4 point', 'test_c3_rb'),
 ('R_b: linearity loosened to 10 %', 'r110/campaign.py', 'R_B_LINEARITY = fractions.Fraction(1, 20)', 'R_B_LINEARITY = fractions.Fraction(1, 10)', 'test_c3_rb'),
 ('R_b: a missing sample taken as 0', 'r110/campaign.py', '        if v is None:\n            raise Underived(f"{target} {key} not sampled at point {point}")', '        if v is None:\n            return 0', 'test_c3_rb'),
 ("R_b: the ledger's objects not compared", 'r110/campaign.py', '        if grew != width * objects:', '        if False:', 'test_c3_rb'),
 ("R_b: the smoke's records compared with the ledger", 'r110/campaign.py', '        grew = sum(per[n][p]["records"] - per[n]["0"]["records"] for n in nodes)', '        grew = sum(per[n][p]["records"] for n in nodes)', 'test_c3_rb'),
 ('R_b: records awaiting reclaim not checked', 'r110/campaign.py', '            if value(n, "arca_node_reclaim_pending_records", p) != 0:', '            if False:', 'test_c3_rb'),
 ('R_b: the GC backlog not checked', 'r110/campaign.py', '        if value("controller", "arca_controller_gc_backlog", p) != 0:', '        if False:', 'test_c3_rb'),
 ('R_b: in-flight and quarantined bytes not checked', 'r110/campaign.py', '                if cap(n, kind, p) != 0:', '                if False:', 'test_c3_rb'),
 ("R_b: a compaction's freed bytes not added back", 'r110/campaign.py', '        h0, h1, h2 = (per[n][p]["headroom"] - freed[p] for p in M_POINT_LABELS)', '        h0, h1, h2 = (per[n][p]["headroom"] for p in M_POINT_LABELS)', 'test_c3_rb'),
 ('R_b: the reclaimed counter taken as what a compaction freed', 'r110/campaign.py', '            freed[p] = dc[1] + dc[2] - dc[0]', '            freed[p] = dc[1]', 'test_c3_rb'),
 ("R_b: the segments' change not checked", 'r110/campaign.py', '            if b["segments"] - a["segments"] != sum(dw) - (dc[1] + dc[2]):', '            if False:', 'test_c3_rb'),
 ('R_b: a counter going back not checked', 'r110/campaign.py', '            if min(dw + dc) < 0:', '            if False:', 'test_c3_rb'),
 ('R_b: a compaction under way at a point not checked', 'r110/campaign.py', '            if not compaction_settled(samples, n, pts[p]["ms"], iv):', '            if False:', 'test_c3_rb'),
 ('R_b: settled compares no counter', 'r110/campaign.py', '    return all(rows[-1][1][k]["value"] == rows[-2][1][k]["value"] for k in COMPACTION_KEYS)', '    return True', 'test_c3_rb'),
 ('R_b: settled against a previous sample of any age', 'r110/campaign.py', '    if len(rows) < 2 or t - rows[-1][0] > interval_ms or rows[-1][0] - rows[-2][0] > 2 * interval_ms:', '    if len(rows) < 2 or t - rows[-1][0] > interval_ms:', 'test_c3_rb'),
 ('R_b: the compaction counters not sampled', 'r110/remote.py', '                     "arca_node_written_bytes_total", "arca_node_compaction_copied_bytes_total",', '', 'test_c3_rb'),
 ('R_b: point 2 read during a compaction', 'r110/driver.py', '                         and self._settled(s) and self._sampled_after(s, t2) and self._snapshot_quiet(s, t2)):', '                         and self._sampled_after(s, t2) and self._snapshot_quiet(s, t2)):', 'test_c3'),
 ('R_b: from an M not Complete', 'r110/campaign.py', '    if not isinstance(result, dict) or result.get("outcome") != COMPLETE or result.get("kind") != "m":', '    if not isinstance(result, dict):', 'test_c3_rb'),
 ('R_b: band and ceilings skipped', 'r110/campaign.py', '    out["s_values"] = s_values(pick["r_b"], campaign_of(cfg.get("run_id")))', '    out["s_values"] = None', 'test_c3_rb'),
 ('R_b: the allotment not checked', 'r110/campaign.py', '            if total != allot:', '            if False:', 'test_c3_rb'),
 ("R_b: point 0 not quiet (the smoke's records may leave between the points)", 'r110/driver.py', '        if not self.wait("3", deadline, lambda s: self._quiet(s) and self._complete(s) and self._settled(s)\n', '        if not self.wait("3", deadline, lambda s: self._complete(s) and self._settled(s)\n', 'test_c3'),
 # Every command line the run starts, parsed by its program (M1's stop).
 ("argv: the load gets the guard's floor option (M1's stop)", 'r110/remote.py', '        if role == "load":\n            return ["--campaign", name]', '        if role == "load":\n            return ["--campaign", name, "--min-free-pct", self.cfg["stop_rules"]["guard"]["min_free_pct"]]', 'test_argv'),
 ('argv: the guard loses the per-cent floor', 'r110/remote.py', '        if role == "guard":\n            return ["--campaign", name, *pct]', '        if role == "guard":\n            return ["--campaign", name]', 'test_argv'),
 ('argv: a node flag renamed', 'r110/remote.py', '"--segment-max-bytes", str(s["segment_max_bytes"]),', '"--segment-max", str(s["segment_max_bytes"]),', 'test_argv'),
 ('argv: the sampler looks for another gateway command line', 'r110/remote.py', '"gateway0": [self.bin, "gateway", "--listen", f"{addr}:{p[\'gateway\']}"],', '"gateway0": [self.bin, "gateway", "--listen-addr", f"{addr}:{p[\'gateway\']}"],', 'test_argv'),
 ('argv: a sentinel option the guard lacks', 'r110/remote.py', '        return ["--campaign", name, *pct, "--max-seconds", c3.run_max_s(self.cfg) + 1800 + 1800]', '        return ["--campaign", name, *pct, "--max-seconds", c3.run_max_s(self.cfg) + 1800 + 1800, "--drain-s", 1800]', 'test_argv'),
 # A rehearsal of M's stages: never a run of the campaign.
 ('rehearsal: the smoke ledger not read', 'r110/campaign.py', '    check_smoke_ledger(cfg["smoke_ledger"], a["smoke_ledger_entry"], cfg["run_id"])', '    pass', 'test_rehearsal'),
 ("rehearsal: another rehearsal's smoke row accepted", 'r110/campaign.py', '    if run_id not in scenario or "rehearsal of M\'s stages" not in scenario:', '    if "rehearsal of M\'s stages" not in scenario:', 'test_rehearsal'),
 ('rehearsal: a fourth attempt accepted', 'r110/campaign.py', '    if not re.fullmatch(r"[123]/3", attempt):', '    if not re.fullmatch(r"[1-9]/3", attempt):', 'test_rehearsal'),
 ('rehearsal: a smoke row with a result accepted', 'r110/campaign.py', '    if result and not result.lower().startswith("pending"):', '    if False:', 'test_rehearsal'),
 ('rehearsal: more than 3 rehearsals accepted', 'r110/campaign.py', '    if sum("rehearsal of M\'s stages" in r[2] for r in rows.values() if len(r) > 2) > 3:', '    if False:', 'test_rehearsal'),
 ("rehearsal: its paths not checked against the campaign's", 'r110/campaign.py', '        why = rehearsal_root_problem(cfg.get("evidence_root")) or rehearsal_paths_problem(cfg)', '        why = rehearsal_root_problem(cfg.get("evidence_root"))', 'test_rehearsal'),
 ("rehearsal: local paths overlapping the campaign's", 'r110/campaign.py', '                return f"{a} {pa} and the campaign\'s {b} {pb} overlap"', '                pass', 'test_rehearsal'),
 ("rehearsal: remote paths overlapping the campaign's", 'r110/campaign.py', '                return f"remote {a} {pa} and the campaign\'s {b} {pb} overlap"', '                pass', 'test_rehearsal'),
 ("rehearsal: any configuration taken as the campaign's", 'r110/campaign.py', '    if not isinstance(camp, dict) or label(camp.get("run_id")) is None:', '    if not isinstance(camp, dict):', 'test_rehearsal'),
 ('rehearsal: a campaign run naming a campaign_config', 'r110/campaign.py', '        for name in ("rehearsal_times", "campaign_config", "smoke_ledger"):', '        for name in ("rehearsal_times",):', 'test_rehearsal'),
 ('rehearsal: judged as an M', 'r110/judge.py', "    if rehearsal:\n        # What M's judgement would say", "    if False:\n        # What M's judgement would say", 'test_rehearsal'),
 ("rehearsal: its timeline reads as an M's", 'r110/driver.py', 'self.tl.update(campaign=c3.REHEARSAL, kind="rehearsal", rehearsal=True)', 'self.tl.update(rehearsal=True)', 'test_rehearsal'),
 ('rehearsal: R_b derived from it', 'r110/campaign.py', '    if label(cfg.get("run_id")) is None or tl.get("rehearsal") or tl.get("kind") == "rehearsal" \\\n            or tl.get("campaign") == REHEARSAL:', '    if False:', 'test_rehearsal'),
 ("rehearsal: its root inside the campaign's", 'r110/campaign.py', '    if any(p.startswith(CAMPAIGN) for p in parts):\n        return', '    if False:\n        return', 'test_rehearsal'),
 ('rehearsal: its root above a ledger', 'r110/campaign.py', '            if any(ledger(n) for n in os.listdir(d)):', '            if False:', 'test_rehearsal'),
 ("rehearsal: its root around the campaign's", 'r110/campaign.py', '        if any(ledgerish(n) for n in dirs + files if not n.startswith(REHEARSAL)):', '        if False:', 'test_rehearsal'),
 ('rehearsal: its root not its own', 'r110/campaign.py', '    if not parts or not parts[-1].startswith(REHEARSAL):', '    if not parts:', 'test_rehearsal'),
 ("rehearsal: a campaign run with a rehearsal's root", 'r110/campaign.py', '            if any(part.startswith(REHEARSAL) for part in str(cfg.get(name, "")).split("/")):', '            if False:', 'test_rehearsal'),
 ('rehearsal: its tools not compared', 'r110/campaign.py', '    if a.get("tools_sha256") != tools_tree or not isinstance(tools_tree, str):', '    if False:', 'test_rehearsal'),
 ('rehearsal: a slot claimed for it', 'r110/campaign.py', '    if label(rid) is None:\n        # A rehearsal (or any other ID) never takes a slot.\n        raise Refused', '    if False:\n        # A rehearsal (or any other ID) never takes a slot.\n        raise Refused', 'test_rehearsal'),
 ('rehearsal: a verdict line for it', 'r110/campaign.py', '    if label(run_id) is None:\n        raise Refused(f"{run_id} is not a run of the {CAMPAIGN} campaign: no verdict line")', '    if False:\n        raise Refused(f"{run_id} is not a run of the {CAMPAIGN} campaign: no verdict line")', 'test_rehearsal'),
 ('rehearsal: an attempt ledger allowed', 'r110/campaign.py', '        if "attempt_ledger" in cfg:\n            error("attempt_ledger: a rehearsal has none', '        if False:\n            error("attempt_ledger: a rehearsal has none', 'test_rehearsal'),
 ('rehearsal: its waits allowed in a campaign run', 'r110/campaign.py', '            if name in cfg:\n                error(f"{name}: a rehearsal\'s only', '            if False:\n                error(f"{name}: a rehearsal\'s only', 'test_rehearsal'),
 ("rehearsal: the campaign's limits for it", 'r110/campaign.py', '    return f"{REHEARSAL}-m" if rehearsal(run_id) else f"{CAMPAIGN}-{kind(run_id)}"', '    return f"{CAMPAIGN}-{kind(run_id)}"', 'test_rehearsal'),
 ("rehearsal: its area may be the campaign's", 'r110/campaign.py', '            if "/r110-c3-" in cfg["remote"].get(name, "")', '            if False and "/r110-c3-" in cfg["remote"].get(name, "")', 'test_rehearsal'),
 ('rehearsal: the driver claims for it', 'r110/driver.py', '        if ledgered and campaign:', '        if third and campaign:', 'test_rehearsal'),
 ('rehearsal: the ledger commands accept it', 'r110/driver.py', '        if not ledgered:\n            print(f"{a.command}: the third campaign\'s runs only (never a rehearsal)"', '        if not third:\n            print(f"{a.command}: the third campaign\'s runs only (never a rehearsal)"', 'test_rehearsal'),
 ("rehearsal: a campaign run's fields in its approval", 'r110/campaign.py', '    bad = [k for k in REHEARSAL_REFUSED if k in a]', '    bad = []', 'test_rehearsal'),
 ('rehearsal: its approval accepted for a campaign run', 'r110/campaign.py', '    if "rehearsal" in a:\n        raise Refused', '    if False:\n        raise Refused', 'test_rehearsal'),
 ("rehearsal: the plan's chain wait", 'r110/driver.py', 'lambda x: self.clock.monotonic() >= dels_done + self.times["chain_s"]', 'lambda x: self.clock.monotonic() >= dels_done + CHAIN_S', 'test_rehearsal'),
 ("rehearsal: the plan's waits for every run", 'r110/campaign.py', '    return dict(REHEARSAL_TIMES) if rehearsal(cfg["run_id"]) else None', '    return dict(REHEARSAL_TIMES)', 'test_rehearsal'),
 # Directories made before their processes; waits that name what blocked them.
 ("targets: stage 2 requires the main load's target too (every run stops)", 'r110/driver.py', '            ready = self.c.ready_targets() if hasattr(self.c, "ready_targets") else self.c.targets()', '            ready = self.c.targets()', 'test_dirs'),
 ("targets: stage 2 requires the main load's target too (an M run)", 'r110/driver.py', '            ready = self.c.ready_targets() if hasattr(self.c, "ready_targets") else self.c.targets()', '            ready = self.c.targets()', 'test_c3'),
 ('targets: a process target ready without its record', 'r110/remote.py', '                if t["kind"] != "proc" or os.path.basename(t["record"])[:-len(".json")] in names]', '                if True]', 'test_dirs'),
 ("targets: the guard's load record not counted", 'r110/remote.py', '        self.started_names = getattr(self, "started_names", []) + ["load-" + sub if sub else "load"]', '        pass', 'test_dirs'),
 ('targets: not checked before any load', 'r110/driver.py', '            if not self.wait("2", min(deadline, self.clock.monotonic() + TARGETS_WAIT_S),\n                             lambda s: self._complete(s, ready)):', '            if False:', 'test_c3'),
 ('targets: the check waits the whole stage', 'r110/driver.py', '            if not self.wait("2", min(deadline, self.clock.monotonic() + TARGETS_WAIT_S),', '            if not self.wait("2", deadline,', 'test_c3'),
 ('targets: an unread target stops as a stage exit', 'r110/driver.py', '                    self._stop("2", "sampler-targets",', '                    self._stop("2", "stage-exit",', 'test_c3'),
 ('M: a finding before any load read as Not run', 'r110/judge.py', '    if span is None and not findings:', '    if span is None:', 'test_c3'),
 ("waits: C3a's window that runs out not named", 'r110/driver.py', '                self._last_blocking = ("5", blocking)\n                return False', '                return False', 'test_driver'),
 ('dirs: a started command writes under the run by an unknown option', 'r110/remote.py', '"-L", f"{self.fdb_data}/l", "--memory", self.cfg["fdb_memory"],', '"-L", f"{self.fdb_data}/l", "--knob_extra_log", f"{self.fdb_data}/x", "--memory", self.cfg["fdb_memory"],', 'test_dirs'),
 ('waits: a smoke sub-run that did not exit not named', 'r110/remote.py', '        self.smoke_waits = getattr(self, "smoke_waits", []) + [', '        _unused = getattr(self, "smoke_waits", []) + [', 'test_dirs'),
 ("dirs: the FoundationDB trace directory not made (the rehearsal's stop)", 'r110/remote.py', 'self.load_dir, self.fdb_data, f"{self.fdb_data}/d", f"{self.fdb_data}/l"] + [', 'self.load_dir, self.fdb_data, f"{self.fdb_data}/d"] + [', 'test_dirs'),
 ("dirs: the nodes' data directories not made", 'r110/remote.py', '                    f"{self.run_dir}/d{i}" for i in range(self.cfg["settings"]["nodes"])]', '                    f"{self.run_dir}/d{i}" for i in range(0)]', 'test_dirs'),
 ('waits: a wait that runs out not recorded', 'r110/driver.py', '                self.tl.setdefault(stage, {}).setdefault("wait_timeouts", []).append(\n                    {"at_ms": self.host_ms(), "blocking": blocking})', '                pass', 'test_c3'),
 ("waits: the stage's stop without what blocked it", 'r110/driver.py', '                       **({"blocking": lb[1]} if lb and lb[0] == st["stage"] else {}))', '                       **{})', 'test_c3'),
 ('waits: a target never sampled not named', 'r110/driver.py', '                self._block(f"target {t}: never sampled")', '                pass', 'test_c3'),
 ('waits: the GC backlog not named', 'r110/driver.py', '            self._block(f"controller arca_controller_gc_backlog: {\'not sampled fresh\' if g is None else g}")', '            pass', 'test_c3'),
 ("waits: a node's value not named", 'r110/driver.py', '                self._block(f"{n} {key}: {\'not sampled fresh\' if v is None else v}")', '                pass', 'test_c3'),
 ('waits: a load step without a result not named', 'r110/driver.py', '            self._last_blocking = (stage, [why])\n        return r', '            pass\n        return r', 'test_c3'),
 # Real metric names (rehearsal 2's audit); points read after their writes.
 ('audit: its lines not marked as an audit', 'r110/tests/audit_evidence.py', '    print("\\n".join(PREFIX + line for line in lines))', '    print("\\n".join(lines))', 'test_real_names'),
 ('M2: the unlabelled index name (never exported)', 'r110/judge.py', 'M2_KEYS = (\'arca_node_index_entries{kind="live"}\',)', 'M2_KEYS = ("arca_node_index_entries",)', 'test_real_names'),
 ("M2: the unlabelled index name, M's judgement", 'r110/judge.py', 'M2_KEYS = (\'arca_node_index_entries{kind="live"}\',)', 'M2_KEYS = ("arca_node_index_entries",)', 'test_c3'),
 ('points: point 2 on a sample from before its writes', 'r110/driver.py', '                         and self._settled(s) and self._sampled_after(s, t2) and self._snapshot_quiet(s, t2)):', '                         and self._settled(s)):', 'test_c3'),
 ('points: a sample counted whatever its start', 'r110/driver.py', '            if x.get("status") in ("ok", "partial") and x.get("started_wall_ms", x.get("ended_wall_ms", 0)) > t:', '            if x.get("status") in ("ok", "partial"):', 'test_c3'),
 # CAP1 and the gate after M and CAP1 (§15 "CAP1"; reviews of #115).
 ('CAP: a controller or node sample gap allowed', 'r110/cap.py', '        if not covered(target):', '        if False:', 'test_cap'),
 ('CAP: a required value not sampled taken', 'r110/cap.py', '        if not ix.series(CONTROLLER, key, t0, t1):', '        if False:', 'test_cap'),
 ('CAP: a controller counter reset ignored', 'r110/cap.py', '        if not judge._monotone(ix.series(CONTROLLER, key, t0, t1)):', '        if False:', 'test_cap'),
 ('CAP: a node counter reset ignored', 'r110/cap.py', '            if not judge._monotone(ix.series(n, key, t0, t1)):', '            if False:', 'test_cap'),
 ('CAP: a process never sampled taken as no restart', 'r110/cap.py', '        if not judge.covered(pts, t0, t1, iv, gap):', '        if False:', 'test_cap'),
 ('CAP: a process restart ignored', 'r110/cap.py', '        elif not judge._monotone(pts):', '        elif False:', 'test_cap'),
 ('CAP: a leadership or fence generation change ignored', 'r110/cap.py', '        if len(vals) > 1:', '        if False:', 'test_cap'),
 ('CAP: not the leader, a fence closed or a node stale ignored', 'r110/cap.py', '        if any(v != want for _, v in ix.series(CONTROLLER, key, t0, t1)):', '        if False:', 'test_cap'),
 ("CAP: a node's fence closed ignored", 'r110/cap.py', '        if any(v != 1 for _, v in ix.series(n, "arca_node_delete_fence_open", t0, t1)):', '        if False:', 'test_cap'),
 ("CAP: a node's fence generation change ignored", 'r110/cap.py', '        if len(gens) > 1:', '        if False:', 'test_cap'),
 ("CAP: a pass skipped for the cluster's state ignored", 'r110/cap.py', '            "arca_controller_leader_lost_total", "arca_controller_delete_fence_generation",\n            "arca_controller_passes_skipped_by_state_total")', '            "arca_controller_leader_lost_total", "arca_controller_delete_fence_generation")', 'test_cap'),
 ("CAP: stage 4's refusal before D1's drain ended ignored", 'r110/cap.py', '        if rs is not None and rs <= t_end:', '        if False:', 'test_cap'),
 # §15 "2026-12-07, after CAP1: corrected rules, CAP2 (slot 4) and S1
 # (slot 5)" (fix A, R5a): the refusal rule by
 # the phase's place in S's order; every other check kept for every phase.
 ('CAP: write refusals in the window ignored (P1)', 'r110/cap.py', '        if name in REFUSAL_FREE:\n            out.append', '        if False:\n            out.append', 'test_cap'),
 ('CAP: fix A reverted (the refusal rule for every phase)', 'r110/cap.py', '        if name in REFUSAL_FREE:\n            out.append', '        if True:\n            out.append', 'test_cap'),
 ('CAP: a refusal beginning inside the window taken', 'r110/cap.py', '        if any(refused[k:]):', '        if False:', 'test_cap'),
 ("CAP: a refusal at the base taken without an earlier stage's recorded start", 'r110/cap.py', '        if not src or not judge.covered(held, src[-1], base_t, iv, gap) or any(x < 3 for _, x in held):', '        if False:', 'test_cap'),
 ("CAP: the carried refusal's course to the base not checked", 'r110/cap.py', '        if not src or not judge.covered(held, src[-1], base_t, iv, gap) or any(x < 3 for _, x in held):', '        if not src:', 'test_cap'),
 ("CAP: a refusal recorded after the base taken as carried", 'r110/cap.py', ' and x["refusal_start_ms"] <= base_t)', ')', 'test_cap'),
 ("CAP: the refusal recorded by the phase's own stage taken as carried", 'r110/cap.py', 'for st, x in tl.items() if st not in stages and isinstance(x, dict)', 'for st, x in tl.items() if isinstance(x, dict)', 'test_cap'),
 ("CAP: a rise of the carried refusal's state taken", 'r110/cap.py', '        if any(b > a for a, b in zip(vals, vals[1:])):', '        if False:', 'test_cap'),
 ('CAP: the carried state checked only up to the base', 'r110/cap.py', '        vals = [x for _, x in held] + [x for _, x in pts[:k]]', '        vals = [x for _, x in held]', 'test_cap'),
 ("CAP: the carried state's fall taken as a rise (4 to 3 refused)", 'r110/cap.py', '        if any(b > a for a, b in zip(vals, vals[1:])):', '        if any(b != a for a, b in zip(vals, vals[1:])):', 'test_cap'),
 ('CAP: the admission state not sampled read as no refusal', 'r110/cap.py', '        if not judge.covered(pts, base_ms, t_end, iv, gap):\n            out.append', '        if False:\n            out.append', 'test_cap'),
 ('CAP: orphans reconciliation removed ignored', 'r110/cap.py', '    for k in ("reconcile_deleted", "node_capacity_refusals", "commit_queue_refusals"):', '    for k in ("node_capacity_refusals", "commit_queue_refusals"):', 'test_cap'),
 ('CAP: shard writes refused for capacity ignored', 'r110/cap.py', '    for k in ("reconcile_deleted", "node_capacity_refusals", "commit_queue_refusals"):', '    for k in ("reconcile_deleted", "commit_queue_refusals"):', 'test_cap'),
 ('CAP: PUTs the commit queue refused ignored', 'r110/cap.py', '    for k in ("reconcile_deleted", "node_capacity_refusals", "commit_queue_refusals"):', '    for k in ("reconcile_deleted", "node_capacity_refusals"):', 'test_cap'),
 ('CAP: the contamination counted from the first delete, not the base', 'r110/cap.py', '    bound, parts = judge.d1_reclaimed_bound(samples, t_s, t_end, v, sub_from=base_ms, queue=True)', '    bound, parts = judge.d1_reclaimed_bound(samples, t_s, t_end, v, queue=True)', 'test_cap'),
 ('CAP: aborted writes or orphans in the count ignored', 'r110/cap.py', '        if x is not None and x > 0:', '        if False:', 'test_cap'),
 ('CAP: a counter part not sampled read as none (its own rule)', 'r110/cap.py', '        if x is None:\n            probs.append', '        if False:\n            probs.append', 'test_cap'),
 ('CAP: a base not quiet taken', 'r110/cap.py', '    if backlog != 0 or any(p != 0 for p in base_pending.values()):', '    if False:', 'test_cap'),
 ('CAP: a GC backlog at the base taken', 'r110/cap.py', '    if backlog != 0 or any(', '    if False or any(', 'test_cap'),
 ("CAP: other stages' deletes in the window ignored", 'r110/cap.py', '    if other:\n', '    if False:\n', 'test_cap'),
 ('CAP: the end on the count alone (nodes not back to their base)', 'r110/cap.py', '        if all(p is not None and p <= base_pending[nn] for nn, p in zip(nodes, now)):', '        if True:', 'test_cap'),
 ('CAP: the end before the count reached 3n', 'r110/cap.py', '        if x - base_r < need:', '        if False:', 'test_cap'),
 ("CAP: a count risen before the chain's floor taken", 'r110/cap.py', '    if t_end <= t_e:\n        probs.append("drained before the chain\'s floor: other records', '    if False:\n        probs.append("drained before the chain\'s floor: other records', 'test_cap'),
 ('CAP: a refused delete counted in the cohort', 'r110/cap.py', '        if all(o is not None and o["result"] in ("refused", "not-sent") for o in res):', '        if False:', 'test_cap'),
 ('CAP: T13 without the 60 s and 15 s', 'r110/cap.py', '        t13 = p1["window_s"] + add', '        t13 = p1["window_s"]', 'test_cap'),
 ("CAP: T13's limit loosened by a second", 'r110/cap.py', '        out["13"] = _verdict(t13 <= lim["13"],', '        out["13"] = _verdict(t13 <= lim["13"] + 1,', 'test_cap'),
 ('CAP: #14 without the 60 s and 15 s', 'r110/cap.py', '        t14 = (p1["end_ms"] - p1["last_ack_ms"]) / 1000 + add', '        t14 = (p1["end_ms"] - p1["last_ack_ms"]) / 1000', 'test_cap'),
 ('CAP: #11 without reading A', 'r110/cap.py', '        ok = None if a is None else (not over and run_s <= lim["run"] and a <= lim["stage5"])', '        ok = None if a is None else (not over and run_s <= lim["run"])', 'test_cap'),
 ("CAP: the churn's trend not required", 'r110/cap.py', '        out["churn"] = _verdict(bool(trend["holds"] and s6["completed"])', '        out["churn"] = _verdict(bool(s6["completed"])', 'test_cap'),
 ('CAP: Complete with a phase not evaluable', 'r110/cap.py', '            if not analysis[name]["evaluable"]:', '            if False:', 'test_cap'),
 ('gate: an unknown taken as met', 'r110/gate.py', '    return UNKNOWN if cond is None else PASS if cond else FAIL', '    return PASS if cond is None else PASS if cond else FAIL', 'test_gate'),
 ('gate: an unknown value left out of the larger', 'r110/gate.py', '    return None if any(x is None for x in xs) else max(xs)', '    return max(x for x in xs if x is not None)', 'test_gate'),
 ('gate: the smaller FoundationDB (#6)', 'r110/gate.py', '    fdb = _max(m_fdb, k_fdb)', '    fdb = min(m_fdb, k_fdb)', 'test_gate'),
 ("gate: S1's own FoundationDB cap not checked (#6)", 'r110/gate.py', '        None if fdb15 is None else fdb15 <= c3.FDB_DIR_CAP_MAX and fdb15 <= sr["fdb_dir_cap_bytes"]),', '        None if fdb15 is None else fdb15 <= c3.FDB_DIR_CAP_MAX),', 'test_gate'),
 ('gate: the smaller evidence (B3)', 'r110/gate.py', '    ev = _max(m_ev, k_ev)', '    ev = min(m_ev, k_ev)', 'test_gate'),
 ("gate: HOST_B's free floor not checked (#8, a past run)", 'r110/gate.py', '    ok = ok and hb["free"] >= need\n', '    ok = ok\n', 'test_gate'),
 ('gate: the roots not checked (#9)', 'r110/gate.py', '            None if None in pct.values() or not cap_ok else all(v >= c3.ROOT_PREFLIGHT_PCT for v in pct.values())),', '            None if None in pct.values() or not cap_ok else all(v >= 0 for v in pct.values())),', 'test_gate'),
 ("gate: CAP2's machine IDs not required (#9)", 'r110/gate.py', '        cap_ok = all(isinstance(k_ids.get(r), str) and k_ids[r] for r in ("HOST_A", "HOST_B")) \\\n            and len(set(k_known)) == len(k_known)', '        cap_ok = True', 'test_gate'),
 ("gate: CAP2's machine IDs not required distinct (#9)", 'r110/gate.py', '            and len(set(k_known)) == len(k_known)', '            and True', 'test_gate'),
 ('gate: the smaller memory (#10)', 'r110/gate.py', '    mem = None if None in (m_mem, k_mem) else max(m_mem, k_mem) + UNSAMPLED_ALLOWANCE', '    mem = None if None in (m_mem, k_mem) else min(m_mem, k_mem) + UNSAMPLED_ALLOWANCE', 'test_gate'),
 ("gate: memory without the unsampled processes' allowance (#10)", 'r110/gate.py', '    mem = None if None in (m_mem, k_mem) else max(m_mem, k_mem) + UNSAMPLED_ALLOWANCE', '    mem = None if None in (m_mem, k_mem) else max(m_mem, k_mem)', 'test_gate'),
 ("gate: memory unknown taken as CAP1's (#10)", 'r110/gate.py', '    mem = None if None in (m_mem, k_mem) else max(m_mem, k_mem) + UNSAMPLED_ALLOWANCE', '    mem = (k_mem or m_mem or 0) + UNSAMPLED_ALLOWANCE', 'test_gate'),
 ('gate: the smaller stage times (#11, #12)', 'r110/gate.py', '    stages = None if t_m is None or t_k is None else {s: max(t_m[s], t_k[s]) for s in "1234567"}', '    stages = None if t_m is None or t_k is None else {s: min(t_m[s], t_k[s]) for s in "1234567"}', 'test_gate'),
 ('gate: the smaller total (#11)', 'r110/gate.py', '    total = None if stages is None else max(sum(t_m.values()) + TRANSITIONS_S, k_h * 3600 + 2 * add)\n    reclaim11 = (cg.get("11") or {}).get("result")', '    total = None if stages is None else min(sum(t_m.values()) + TRANSITIONS_S, k_h * 3600 + 2 * add)\n    reclaim11 = (cg.get("11") or {}).get("result")', 'test_gate'),
 ("gate: the churn without M's (#15)", 'r110/gate.py', '                    PASS if (k_churn == PASS and m_churn) else FAIL,', '                    PASS if k_churn == PASS else FAIL,', 'test_gate'),
 ("gate: CAP1's row without its outcome", 'r110/gate.py', '    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES)\n', '    valid = True and kres.get("kind") == c3.CAP and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES)\n', 'test_gate'),
 ('gate: MET with a row not passed', 'r110/gate.py', '"verdict": MET if all(r["result"] == PASS for r in rows) and len(rows) == len(order)', '"verdict": MET if len(rows) == len(order)', 'test_gate'),
 ('gate: MET without every row', 'r110/gate.py', '"verdict": MET if all(r["result"] == PASS for r in rows) and len(rows) == len(order)', '"verdict": MET if all(r["result"] == PASS for r in rows)', 'test_gate'),
 ('gate: sizes from an incomplete collection', 'r110/gate.py', '    if not man.get("complete") or not isinstance(files, list)', '    if not isinstance(files, list)', 'test_gate'),
 ('gate: sizes from walking the directory', 'r110/gate.py', '    size = lambda pre: sum(f["size"] for f in files if f["path"].startswith(pre))  # noqa: E731', '    size = lambda pre: sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs)  # noqa: E731', 'test_gate'),
 ('gate: the record inside an evidence directory', 'r110/gate.py', '        if os.path.commonpath([out, os.path.realpath(d)]) == os.path.realpath(d):', '        if False:', 'test_gate'),
 ('gate: the record overwritten', 'r110/gate.py', '    with open(path, "xb") as f:', '    with open(path, "wb") as f:', 'test_gate'),
 ('campaign: S1 after a CAP2 not Complete', 'r110/campaign.py', '        if "cap2" not in by or verdict(entries, by["cap2"]) != COMPLETE:', '        if "cap2" not in by or verdict(entries, by["cap2"]) is None:', 'test_c3'),
 ('campaign: S1 without CAP2', 'r110/campaign.py', '        if "cap2" not in by or verdict(entries, by["cap2"]) != COMPLETE:', '        if False:', 'test_c3'),
 ("campaign: the gate not checked at S1's claim", 'r110/campaign.py', '            check_gate(entries, approval, rid, cfg)', '            pass', 'test_cap'),
 ('campaign: the gate not computed again at the claim', 'r110/campaign.py', '    if norm(again["rows"]) != norm(rows) or again["verdict"] != rec.get("verdict"):', '    if False:', 'test_gate'),
 ("campaign: the gate's rows not computed again", 'r110/campaign.py', '    if norm(again["rows"]) != norm(rows) or again["verdict"] != rec.get("verdict"):', '    if again["verdict"] != rec.get("verdict"):', 'test_gate'),
 ("campaign: the record's sha256 not compared", 'r110/campaign.py', '    if _sha(raw) != approval.get("gate_record_sha256"):\n        raise Refused("gate_record_sha256: the record differs from the approved one")', '    if False:\n        raise Refused("gate_record_sha256: the record differs from the approved one")', 'test_cap'),
 ('campaign: a record not met accepted', 'r110/campaign.py', '            or any(r.get("result") != "PASS" for r in rows) or rec.get("verdict") != "MET":', '            or False:', 'test_cap'),
 ('campaign: a record without the 15 conditions accepted', 'r110/campaign.py', '    if not isinstance(rows, list) or not want <= {r.get("n") for r in rows if isinstance(r, dict)} \\', '    if not isinstance(rows, list) \\', 'test_cap'),
 ("campaign: the record's names not compared", 'r110/campaign.py', '        if v is None or rec.get(k) != v:\n            raise Refused(f"the gate\'s record: {k}', '        if False:\n            raise Refused(f"the gate\'s record: {k}', 'test_cap'),
 ("campaign: CAP2's result digest not compared", 'r110/campaign.py', '    if cap is None or last.get(cap, {}).get("result_sha256") != approval.get("cap_result_sha256"):', '    if cap is None:', 'test_c3_revision'),
 ("campaign: S1's approval without the gate's fields", 'r110/campaign.py', '    if lb == "s1":\n        if not (re.fullmatch', '    if False:\n        if not (re.fullmatch', 'test_cap'),
 ("campaign: the gate's fields in another approval", 'r110/campaign.py', '    elif any(x in a for x in GATE_FIELDS):', '    elif False:', 'test_cap'),
 ("campaign: CAP1's approval without kind and judged", 'r110/campaign.py', '        if a.get("kind") != CAP or a.get("judged") is not False:', '        if False:', 'test_cap'),
 ("campaign: CAP1's fields in an M's or an S's approval", 'r110/campaign.py', '    elif "kind" in a or "judged" in a:', '    elif False:', 'test_cap'),
 ('campaign: an M after CAP1', 'r110/campaign.py', '        if "cap1" in by:\n            raise Refused("no M after CAP1")', '        if False:\n            raise Refused("no M after CAP1")', 'test_cap'),
 ('campaign: CAP1 without a Complete M', 'r110/campaign.py', '        if m is None or verdict(entries, m) != COMPLETE:\n            raise Refused("CAP1 needs', '        if m is None:\n            raise Refused("CAP1 needs', 'test_cap'),
 ('campaign: CAP1 closed as Inconclusive', 'r110/campaign.py', '        outcome, sha = (INCOMPLETE if kind(run_id) in ("m", CAP) else judge.INCONCLUSIVE), None', '        outcome, sha = (INCOMPLETE if kind(run_id) in ("m",) else judge.INCONCLUSIVE), None', 'test_cap'),
 ("campaign: CAP1 without S's values", 'r110/campaign.py', '    if k in S_KINDS:\n        try:\n            want = s_values', '    if k == "s":\n        try:\n            want = s_values', 'test_cap'),
 ("campaign: CAP1 on M's limits", 'r110/campaign.py', '    if kind(run_id) == CAP:\n        # CAP1 runs', '    if False:\n        # CAP1 runs', 'test_cap'),
 ('judge: a CAP timeline judged', 'r110/judge.py', '    if tl.get("kind") == "cap":\n        # CAP1', '    if False:\n        # CAP1', 'test_cap'),
 ('driver: CAP1 judged for R-110', 'r110/driver.py', '        elif self.kind == c3.CAP:', '        elif False:', 'test_cap'),
 # Review of #117: CAP1's outcome, cap.gate's limits, the base's age, each row of the gate.
 ('CAP outcome: watched counters ignored', 'r110/cap.py', '    findings += [f"{t} {k}" for t, k in watch if any(x > 0 for _, x in judge.series(samples, t, k))]', '    findings += []', 'test_cap'),
 ('CAP outcome: strict write ownership not checked', 'r110/cap.py', '    if span:\n        findings += [f"{n} arca_node_write_ownership_strict not 1"', '    if False:\n        findings += [f"{n} arca_node_write_ownership_strict not 1"', 'test_cap'),
 ('CAP outcome: verification violations ignored', 'r110/cap.py', '    if vr.get("violations"):', '    if False:', 'test_cap'),
 ('CAP outcome: scrub findings ignored', 'r110/cap.py', '    if (isinstance(by, list) and sum(by)) or (s7.get("manifest_findings") or 0) > 0:', '    if (s7.get("manifest_findings") or 0) > 0:', 'test_cap'),
 ('CAP outcome: manifest findings ignored', 'r110/cap.py', '    if (isinstance(by, list) and sum(by)) or (s7.get("manifest_findings") or 0) > 0:', '    if isinstance(by, list) and sum(by):', 'test_cap'),
 ('CAP outcome: an integrity stop not a finding', 'r110/cap.py', '    if stop and common.reason_class(stop.get("reason")) == "integrity":', '    if False:', 'test_cap'),
 ('CAP outcome: samples or ledger not read taken', 'r110/cap.py', '    if not have:\n', '    if False:\n', 'test_cap'),
 ("CAP outcome: stage 7's verification incomplete taken", 'r110/cap.py', '    if "end_ms" not in s7 or not isinstance(vr, dict) or not vr.get("complete"):', '    if False:', 'test_cap'),
 ('CAP outcome: the scrub incomplete taken', 'r110/cap.py', '    if s7.get("scrub_findings") is None:', '    if False:', 'test_cap'),
 ('CAP outcome: the churn not established taken', 'r110/cap.py', '    if not (tl.get("6") or {}).get("completed"):', '    if False:', 'test_cap'),
 ('CAP outcome: the binary not shown taken', 'r110/cap.py', '    for why in (judge.binary_unverified(tl), judge.baseline_probe_lost(tl)):', '    for why in (judge.baseline_probe_lost(tl),):', 'test_cap'),
 ('CAP outcome: a lost baseline probe taken', 'r110/cap.py', '    for why in (judge.binary_unverified(tl), judge.baseline_probe_lost(tl)):', '    for why in (judge.binary_unverified(tl),):', 'test_cap'),
 ('CAP outcome: a stop Complete', 'r110/cap.py', '    elif stop or missing or findings:', '    elif missing or findings:', 'test_cap'),
 ('CAP: #11 a stage over its maximum taken', 'r110/cap.py', '        ok = None if a is None else (not over and run_s <= lim["run"] and a <= lim["stage5"])', '        ok = None if a is None else (run_s <= lim["run"] and a <= lim["stage5"])', 'test_cap'),
 ('CAP: #11 the run above 15 h taken', 'r110/cap.py', '        ok = None if a is None else (not over and run_s <= lim["run"] and a <= lim["stage5"])', '        ok = None if a is None else (not over and a <= lim["stage5"])', 'test_cap'),
 ("CAP: #14's limit loosened by a second", 'r110/cap.py', '        out["14"] = _verdict(None if t14 is None else t14 <= lim["14"],', '        out["14"] = _verdict(None if t14 is None else t14 <= lim["14"] + 1,', 'test_cap'),
 ('CAP: a base sample of any age', 'r110/cap.py', '        if t_s - t <= gap * iv:', '        if True:', 'test_cap'),
 ('gate: row 1 an M not Complete', 'r110/gate.py', '    ok1 = mres.get("outcome") == c3.COMPLETE and mres.get("kind") == "m" and bool(meas) \\\n        and all(x.get("measured") for x in meas.values())\n    rows.append(row("1", "M Complete', '    ok1 = mres.get("kind") == "m" and bool(meas) \\\n        and all(x.get("measured") for x in meas.values())\n    rows.append(row("1", "M Complete', 'test_gate'),
 ('gate: row 1 a measurement missing', 'r110/gate.py', '        and all(x.get("measured") for x in meas.values())\n    rows.append(row("1", "M Complete', '        and True\n    rows.append(row("1", "M Complete', 'test_gate'),
 ('gate: row 2 R_b not derived', 'r110/gate.py', '_ok(d is not None and why is None or d == "outside"),\n                    value=r_b, reason=why))\n    rows.append(row("3", "R_b in its band"', '_ok(True),\n                    value=r_b, reason=why))\n    rows.append(row("3", "R_b in its band"', 'test_gate'),
 ("gate: row 3 R_b's band", 'r110/gate.py', '                                               and c3.R_B_BAND[0] <= r_b <= c3.R_B_BAND[1]),', '                                               ),', 'test_gate'),
 ("gate: row 4 S1's values not compared", 'r110/gate.py', '    ok4 = None if sv is None else all(ss.get(x) == sv[x] for x in c3.s_fractions(camp)) and cap_r_b', '    ok4 = None if sv is None else True and cap_r_b', 'test_gate'),
 ("gate: row 5 C2's unit", 'r110/gate.py', '_ok(sb.get("within_1pct")), value=sb.get("measured"),\n                    limit=sb.get("expected")))\n    if sv is None:\n        return _record(m, k', '_ok(True), value=sb.get("measured"),\n                    limit=sb.get("expected")))\n    if sv is None:\n        return _record(m, k', 'test_gate'),
 ("gate: row 7 the rows' 12 GiB", 'r110/gate.py', '                    _ok(None if None in (form, use) else form <= 12 * GIB and use <= sr["max_test_dir_bytes"]),', '                    _ok(None if None in (form, use) else use <= sr["max_test_dir_bytes"]),', 'test_gate'),
 ("gate: row 7 the use against S1's cap", 'r110/gate.py', '                    _ok(None if None in (form, use) else form <= 12 * GIB and use <= sr["max_test_dir_bytes"]),', '                    _ok(None if None in (form, use) else form <= 12 * GIB),', 'test_gate'),
 ("gate: row 8 HOST_C's floor in S1's headroom", 'r110/gate.py', '        ok = ok and left >= floor\n', '        ok = ok\n', 'test_gate'),
 ('gate: row 9 with one preflight', 'r110/gate.py', '    if len(pre) < 2:', '    if not pre:', 'test_gate'),
 # §15 "after CAP1: corrected rules" (fix B): row 8 per machine and file system.
 ("gate: fix B reverted (S1's headroom against the larger floor of both runs' operators)", 'r110/gate.py', '    out = {"m_fitness": fitness(m), "cap_fitness": fitness(k), "s1_headroom": headroom(k, s1, ev)}', '    out = {"m_fitness": fitness(m), "cap_fitness": fitness(k), "s1_headroom": (lambda h, f: dict(h, result=_ok(all(c["left"] >= max(c["floor"], f) for c in h["operator"]))) if "operator" in h else h)(headroom(k, s1, ev), max(x["floor"] for x in operator_readings(m, identity)))}', 'test_gate'),
 ("gate: fix B reverted (a past run against the smaller free of both runs' operators)", 'r110/gate.py', '    out = {"m_fitness": fitness(m), "cap_fitness": fitness(k), "s1_headroom": headroom(k, s1, ev)}', '    out = {"m_fitness": (lambda a, b: dict(a, result=_ok(all(min(x["free"] for x in a["operator"] + b["operator"]) - sum(c["added_after"].values()) >= c["floor"] for c in a["operator"]))) if "operator" in a and "operator" in b else a)(fitness(m), fitness(k)), "cap_fitness": fitness(k), "s1_headroom": headroom(k, s1, ev)}', 'test_gate'),
 ("gate: a past run's operator floor not checked (#8)", 'r110/gate.py', '        ok = ok and left >= g["floor"]\n', '        ok = ok\n', 'test_gate'),
 ("gate: one file system's free summed over its paths", 'r110/gate.py', '        g["free"], g["floor"] = min(g["free"], r["free"]), max(g["floor"], r["floor"])', '        g["free"], g["floor"] = (g["free"] + r["free"] if g["readings"] else r["free"]), max(g["floor"], r["floor"])', 'test_gate'),
 ('gate: one file system read with two sizes taken', 'r110/gate.py', '        if g["total"] != r["total"]:', '        if False:', 'test_gate'),
 ("gate: S1's evidence added to every file system", 'r110/gate.py', '        ev_here = fs in ev_fs\n', '        ev_here = True\n', 'test_gate'),
 ("gate: CAP2's evidence not reserved", 'r110/gate.py', '"cap2_evidence": k.operator_bytes if ev_here else 0', '"cap2_evidence": 0', 'test_gate'),
 ("gate: S1's evidence not reserved", 'r110/gate.py', '"s1_evidence": 2 * math.ceil(ev) if ev_here', '"s1_evidence": 0 if ev_here', 'test_gate'),
 ("gate: the guard's floor below a recorded one taken", 'r110/gate.py', '"s1_guard": _guard_floor(g["total"], s1),', '"s1_guard": 0,', 'test_gate'),
 ("gate: HOST_C's root shown without the floor applied", 'r110/gate.py', '"floor": floor, "floor_from": sorted(x for x, v in bases.items() if v == floor),', '"floor": g["floor"] or 0, "floor_from": sorted(x for x, v in bases.items() if v == floor),', 'test_gate'),
 ('gate: row 9 two machine IDs of one host taken', 'r110/gate.py', '            pct[h] = None if len(known) > 1 or any(', '            pct[h] = None if any(', 'test_gate'),
 ('revision: the mapping read again by its path for the recomputation', 'r110/campaign.py', 'ident["path"], ident_raw,\n', 'ident["path"],\n', 'test_c3_revision'),
 ("gate: CAP2's run directories not counted on HOST_B", 'r110/gate.py', '    left = hb["free"] - math.ceil(kept)\n', '    left = hb["free"]\n', 'test_gate'),
 ("gate: CAP2's operator not shown to be HOST_C", 'r110/gate.py', '    if not isinstance(hc.get("machine_id"), str) or any(r["machine_id"] != hc["machine_id"] for r in rs):', '    if False:', 'test_gate'),
 ('gate: S1 writing elsewhere than CAP2 read', 'r110/gate.py', '    if s1.get("host_roles") != roles or any(s1.get(x) != kc.get(x) for x in ("evidence_root", "attempt_ledger",', '    if False and any(s1.get(x) != kc.get(x) for x in ("evidence_root", "attempt_ledger",', 'test_gate'),
 ('gate: a mapping of another preflight taken', 'r110/gate.py', '    if mapped is not None and (own_only or mapped.get("preflight_sha256") != run.preflight_sha256):', '    if mapped is not None and own_only:', 'test_gate'),
 ('gate: a reading without an identity guessed', 'r110/gate.py', '            if e is None:\n                return f"{run.run_id}: local_space.{name} has no identity', '            if e is None:\n                e = {"host": "?", "filesystem": NOT_RECORDED, "purpose": "?", "source": "?"}\n            if e is None:\n                return f"{run.run_id}: local_space.{name} has no identity', 'test_gate'),
 ('gate: any number taken as bytes', 'r110/gate.py', '    return v if type(v) is int and v >= 0 else None', '    return v', 'test_gate'),
 ('gate: row 8 PASS with a part not known', 'r110/gate.py', '    out["result"] = UNKNOWN if UNKNOWN in res else PASS if all(x == PASS for x in res) else FAIL', '    out["result"] = PASS if all(x in (PASS, UNKNOWN) for x in res) else FAIL', 'test_gate'),
 ('gate: CAP1 (or any run) taken as CAP2', 'r110/gate.py', '    if c3.label(k.run_id) not in caps or c3.campaign_of(k.run_id) != camp or c3.label(s1.get("run_id")) != "s1":', '    if False:', 'test_gate'),
 ("remote: the operator's readings without their machine and file system", 'r110/remote.py', '"measured": q, "at_ms": int(time.time() * 1000)}, **fs_identity(q))', '"measured": q, "at_ms": int(time.time() * 1000)})', 'test_c3_hosts'),
 ("remote: a mount above the device's", 'r110/remote.py', '    while os.path.dirname(mount) != mount and os.stat(os.path.dirname(mount)).st_dev == dev:', '    while os.path.dirname(mount) != mount:', 'test_c3_hosts'),
 # The slot revision (CAP2 in slot 4, S1 in slot 5).
 ('revision: slot 5 (or 4) for any run', 'r110/campaign.py', '    if revised and REVISION["slots"].get(lb) != len(rs) + 1:', '    if False:', 'test_cap'),
 ('revision: CAP2 or S1 without it', 'r110/campaign.py', '    if not revised and (lb in ("cap2", "s1") or "cap2" in by):', '    if False:', 'test_c3_revision'),
 ('revision: five slots for an approval of the earlier rule', 'r110/campaign.py', '    top = REVISION["max_runs"] if revised else MAX_RUNS\n    if len(rs) >= top:', '    top = REVISION["max_runs"]\n    if len(rs) >= top:', 'test_c3_revision'),
 ('revision: slot 5 in an approval of the earlier rule', 'r110/campaign.py', '    top = C4_MAX_RUNS if c4 else C5_MAX_RUNS if c5 else REVISION["max_runs"] if revised else MAX_RUNS\n    if camp == CAMPAIGN_L:', '    top = C4_MAX_RUNS if c4 else C5_MAX_RUNS if c5 else REVISION["max_runs"]\n    if camp == CAMPAIGN_L:', 'test_c3_revision'),
 ("revision: the approval's slot not the revision's", 'r110/campaign.py', '    if revised and a["campaign_slot"] != REVISION["slots"][lb]:', '    if False:', 'test_c3_revision'),
 ('revision: its marker not required', 'r110/campaign.py', '        if not revised:\n            raise Refused(f"campaign_revision:', '        if False:\n            raise Refused(f"campaign_revision:', 'test_c3_revision'),
 ("revision: the configuration's marker not compared", 'r110/campaign.py', '    return a.get("campaign_revision") == REVISION and cfg.get("campaign_revision") == REVISION \\', '    return a.get("campaign_revision") == REVISION \\', 'test_c3_revision'),
 ('revision: CAP2 after a Complete CAP1', 'r110/campaign.py', '        if "cap1" not in by or verdict(entries, by["cap1"]) not in (INCOMPLETE, NOT_RUN):', '        if "cap1" not in by or verdict(entries, by["cap1"]) is None:', 'test_c3'),
 ('revision: CAP2 without CAP1', 'r110/campaign.py', '        if "cap1" not in by or verdict(entries, by["cap1"]) not in (INCOMPLETE, NOT_RUN):', '        if False:', 'test_c3_revision'),
 ("revision: the documentation-only S1's run ID claimed", 'r110/campaign.py', '    if run_id in RETIRED:', '    if False:', 'test_c3_revision'),
 ("revision: the documentation-only S1's configuration claimed", 'r110/campaign.py', '        if approval.get("config_sha256") in RETIRED:', '        if False:', 'test_c3_revision'),
 ("revision: S1's gate on CAP1", 'r110/campaign.py', '    cap = by.get("cap2")\n', '    cap = by.get("cap1")\n', 'test_c3_revision'),
 ('revision: the capacity identity mapping not compared', 'r110/campaign.py', '    if _sha(ident_raw) != ident["sha256"]:', '    if False:', 'test_c3_revision'),
 ('revision: pin changes from two runs only', 'r110/campaign.py', '                out.setdefault((item, was), []).append(rid)', '                out.setdefault((item, was), []).append(rid) if len(out) < 2 else None', 'test_c3_revision'),
 ('gate: row 10 with an available memory missing', 'r110/gate.py', '    limit10 = None if len(avail) < 4 or None in avail else min(avail) - 2 * GIB', '    limit10 = None if not avail or None in avail else min(avail) - 2 * GIB', 'test_gate'),
 ('gate: row 10 the limit', 'r110/gate.py', '        None if None in (mem, limit10) else mem <= limit10), value=mem, limit=limit10,\n        formula="max(M:', '        None if None in (mem, limit10) else True), value=mem, limit=limit10,\n        formula="max(M:', 'test_gate'),
 ("gate: row 11 each stage's maximum", 'r110/gate.py', '        all(stages[s] <= mx[s] for s in stages) and total <= S_HOURS * 3600 and reclaim11 == PASS)', '        total <= S_HOURS * 3600 and reclaim11 == PASS)', 'test_gate'),
 ('gate: row 11 the 15 h', 'r110/gate.py', '        all(stages[s] <= mx[s] for s in stages) and total <= S_HOURS * 3600 and reclaim11 == PASS)', '        all(stages[s] <= mx[s] for s in stages) and reclaim11 == PASS)', 'test_gate'),
 ("gate: row 11 the reclaim's own", 'r110/gate.py', '        all(stages[s] <= mx[s] for s in stages) and total <= S_HOURS * 3600 and reclaim11 == PASS)', '        all(stages[s] <= mx[s] for s in stages) and total <= S_HOURS * 3600)', 'test_gate'),
 ("gate: row 12 stage 7's 240 min", 'r110/gate.py', '_ok(None if stages is None else stages["7"] <= 240 * 60)', '_ok(None if stages is None else True)', 'test_gate'),
 ('gate: B1 the attempts', 'r110/gate.py', '_ok(att <= lim.get("max_attempts", 0))', '_ok(True)', 'test_gate'),
 ('gate: B2 the PUT bytes', 'r110/gate.py', '_ok(pb <= lim.get("max_body_bytes", 0))', '_ok(True)', 'test_gate'),
 ('gate: B3 the 2 GiB row', 'r110/gate.py', '        None if ev is None else ev <= c3.TEST_DIR_EXTRA), value=ev,', '        None if ev is None else True), value=ev,', 'test_gate'),
 ("gate: CAP1's row without its kind", 'r110/gate.py', '    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES)\n    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in', '    valid = kres.get("outcome") == c3.COMPLETE and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES)\n    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in', 'test_gate'),
 ("gate: CAP1's row judged", 'r110/gate.py', '    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES)\n    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in', '    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES)\n    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in', 'test_gate'),
 ("gate: CAP1's row with a phase not evaluable", 'r110/gate.py', '        and all(rep[p]["evaluable"] for p in cap.PHASES)\n    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in', '        and True\n    # A campaign whose CAP runs stage 4 refusal-first (r110-c6): its CAP in', 'test_gate'),
 ('campaign: CAP1 after an S of the earlier rule', 'r110/campaign.py', '        if any(x in by for x in ("s1", "s2", "s3")):\n            raise Refused("no CAP1 after an S run")', '        if False:\n            raise Refused("no CAP1 after an S run")', 'test_cap'),
 # The fourth campaign, r110-c4 (§15 "2026-12-10, a new campaign r110-c4").
 ('c4: run IDs beyond cap1, cap2 and s1', 'r110/campaign.py', 'RUN_ID4 = re.compile(r"r110-c4-(cap[12]|s1)-', 'RUN_ID4 = re.compile(r"r110-c4-(cap[123]|m[12]|s[123])-', 'test_c4'),
 ("c4: another campaign's name in a configuration", 'r110/campaign.py', '        if cfg.get("campaign") != camp:', '        if cfg.get("campaign") not in (CAMPAIGN, CAMPAIGN4):', 'test_c4'),
 ("c4: r110-c3's revision in an r110-c4 configuration", 'r110/campaign.py', '            if "campaign_revision" in cfg:\n                error(f"campaign_revision: {CAMPAIGN}\'s only', '            if False:\n                error(f"campaign_revision: {CAMPAIGN}\'s only', 'test_c4'),
 ('c4: the inherited M not checked in a configuration', 'r110/campaign.py', '            why = inherited_m_problem(cfg)\n            if why:\n                error(why)', '            why = None\n            if why:\n                error(why)', 'test_c4'),
 ('c4: an inherited M in an r110-c3 configuration', 'r110/campaign.py', '        if camp != CAMPAIGN4 and "inherited_m" in cfg:', '        if False:', 'test_c4'),
 ("c4: the inherited M's fields not all required", 'r110/campaign.py', '    if not isinstance(im, dict) or set(im) != set(INHERITED_M) - {"r_b"} | set(INHERITED_PATHS):', '    if not isinstance(im, dict):', 'test_c4'),
 ('c4: a pinned value of the inherited M not compared', 'r110/campaign.py', '        if k != "r_b" and im[k] != v:', '        if False:', 'test_c4'),
 ("c4: the inherited M's paths not absolute", 'r110/campaign.py', '        if not (isinstance(p, str) and os.path.isabs(p) and os.path.normpath(p) == p):\n            return f"inherited_m.{k}', '        if not isinstance(p, str):\n            return f"inherited_m.{k}', 'test_c4'),
 ("c4: M's evidence directory of another run", 'r110/campaign.py', '    if os.path.basename(im["evidence_dir"]) != INHERITED_M["run_id"]:', '    if False:', 'test_c4'),
 ("c4: an R_b other than M2's", 'r110/campaign.py', '    if (cfg.get("settings") or {}).get("r_b") != INHERITED_M["r_b"]:', '    if False:', 'test_c4'),
 ("c4: the campaign's paths inside r110-c3's", 'r110/campaign.py', '        if isinstance(p, str) and p and any(_within(p, t) or _within(t, p) for t in theirs):', '        if False:', 'test_c4'),
 ('c4: an approval of another campaign', 'r110/campaign.py', '    if a.get("campaign") != camp or a.get("campaign_run") != lb:', '    if a.get("campaign") not in (CAMPAIGN, CAMPAIGN4) or a.get("campaign_run") != lb:', 'test_c4'),
 ('c4: the plan record not required', 'r110/campaign.py', '    if rec is not None and a.get("campaign_record") != rec:', '    if False:', 'test_c4'),
 ('c4: the plan record in an r110-c3 approval', 'r110/campaign.py', '    if rec is None and "campaign_record" in a:', '    if False:', 'test_c4'),
 ("c4: r110-c3's revision in an r110-c4 approval", 'r110/campaign.py', '        if "campaign_revision" in a:\n            raise Refused(f"campaign_revision: {CAMPAIGN}\'s only', '        if False:\n            raise Refused(f"campaign_revision: {CAMPAIGN}\'s only', 'test_c4'),
 ('c4: five slots in an approval', 'r110/campaign.py', '    top = C4_MAX_RUNS if c4 else C5_MAX_RUNS if c5 else REVISION["max_runs"] if revised else MAX_RUNS', '    top = REVISION["max_runs"] if c4 else C5_MAX_RUNS if c5 else REVISION["max_runs"] if revised else MAX_RUNS', 'test_c4'),
 ("c4: a ledger's init of another campaign", 'r110/campaign.py', '            if e.get("event") != "init" or e.get("campaign") != campaign:', '            if e.get("event") != "init" or e.get("campaign") not in (CAMPAIGN, CAMPAIGN4):', 'test_c4'),
 ('c4: a ledger line of another campaign', 'r110/campaign.py', '        elif e.get("event") not in ("contact", "verdict") or campaign_of(e.get("run_id")) != campaign:', '        elif e.get("event") not in ("contact", "verdict") or label(e.get("run_id")) is None:', 'test_c4'),
 ("c4: init-ledger writes r110-c3's", 'r110/driver.py', 'datetime.timezone.utc)).isoformat(), c3.campaign_of(cfg["run_id"]))}', 'datetime.timezone.utc)).isoformat())}', 'test_c4'),
 ("c4: r110-c3's slot rules for r110-c4", 'r110/campaign.py', '    if campaign_of(run_id) == CAMPAIGN4:\n        return _slot_c4(entries, rs, lb)', '    if False:\n        return _slot_c4(entries, rs, lb)', 'test_c4'),
 ('c4: a second run ID for the same run', 'r110/campaign.py', '        raise Refused(f"{CAMPAIGN4}\'s run {lb} took its slot as {by[lb]}: a new run ID adds none")', '        pass', 'test_c4'),
 ('c4: more than three runs', 'r110/campaign.py', '    if len(rs) >= C4_MAX_RUNS:', '    if False:', 'test_c4'),
 ('c4: CAP2 after a Complete CAP1', 'r110/campaign.py', '        if v is None or v == COMPLETE:', '        if v is None:', 'test_c4'),
 ("c4: CAP2 without CAP1's verdict", 'r110/campaign.py', '        if v is None or v == COMPLETE:', '        if v == COMPLETE:', 'test_c4'),
 ('c4: S1 without a Complete CAP', 'r110/campaign.py', '        if not any(verdict(entries, by[x]) == COMPLETE for x in ("cap1", "cap2") if x in by):', '        if not by:', 'test_c4'),
 ('c4: the inherited M not verified at the claim', 'r110/campaign.py', '        if campaign_of(rid) == CAMPAIGN4:\n            check_inherited_m(cfg)', '        if False:\n            check_inherited_m(cfg)', 'test_c4'),
 ("c4: the claim's check without the configuration's", 'r110/campaign.py', '    why = inherited_m_problem(cfg)\n    if why:\n        raise Refused(why)', '    why = None\n    if why:\n        raise Refused(why)', 'test_c4'),
 ("c4: r110-c3's ledger not at its final head", 'r110/campaign.py', '    if anchor(shas) != pin["c3_ledger_head"]:', '    if False:', 'test_c4'),
 ("c4: M's evidence directory not r110-c3's", 'r110/campaign.py', '    if r.get("evidence_dir") != im["evidence_dir"]:', '    if False:', 'test_c4'),
 ("c4: M2's recorded result not compared", 'r110/campaign.py', '    if not vs or vs[-1].get("result_sha256") != pin["result_sha256"] \\\n            or verdict(entries, pin["run_id"]) != COMPLETE:', '    if not vs \\\n            or verdict(entries, pin["run_id"]) != COMPLETE:', 'test_c4'),
 ("c4: M2's verdict not read", 'r110/campaign.py', '    if not vs or vs[-1].get("result_sha256") != pin["result_sha256"] \\\n            or verdict(entries, pin["run_id"]) != COMPLETE:', '    if not vs or vs[-1].get("result_sha256") != pin["result_sha256"]:', 'test_c4'),
 ("c4: M's files not compared with the pin", 'r110/campaign.py', '    if inherited_digest(digests) != pin["manifest_sha256"]:', '    if False:', 'test_c4'),
 ("c4: S1's gate on a CAP not Complete", 'r110/campaign.py', 'if x in by and verdict(entries, by[x]) == COMPLETE), None)', 'if x in by), None)', 'test_c4'),
 ("c4: the gate record's M digest and head not compared", 'r110/campaign.py', '("c3_ledger_head", INHERITED_M["c3_ledger_head"])) if c4 else ()):', '("c3_ledger_head", INHERITED_M["c3_ledger_head"])) if False else ()):', 'test_c4'),
 ('c4: the gate on an M not pinned', 'r110/gate.py', '        if (m.run_id, m.result_sha256, m.digest()) != (pin["run_id"], pin["result_sha256"], pin["manifest_sha256"]):', '        if False:', 'test_c4'),
 ("c4: the gate without M's files' digest", 'r110/gate.py', '        if (m.run_id, m.result_sha256, m.digest()) != (pin["run_id"], pin["result_sha256"], pin["manifest_sha256"]):', '        if (m.run_id, m.result_sha256) != (pin["run_id"], pin["result_sha256"]):', 'test_c4'),
 ('c4: the gate on a CAP of another campaign', 'r110/gate.py', '    if c3.label(k.run_id) not in caps or c3.campaign_of(k.run_id) != camp or c3.label(s1.get("run_id")) != "s1":', '    if c3.label(k.run_id) not in caps or c3.label(s1.get("run_id")) != "s1":', 'test_c4'),
 ('c4: a file of M not read counted', 'r110/gate.py', '        if any(n not in self.digests for n in names):\n            return None', '        if False:\n            return None', 'test_c4'),
 ('c4: not judged as amended', 'r110/judge.py', 'AMENDED = (CAMPAIGN, "r110-c3", "r110-rh", "r110-c4", "r110-c5", "r110-c6", "r110-c7", "r110-l")', 'AMENDED = (CAMPAIGN, "r110-c3", "r110-rh", "r110-c5", "r110-c6", "r110-c7", "r110-l")', 'test_c4'),
 ('c4: the timeline names r110-c3', 'r110/driver.py', '            self.tl["campaign"] = c3.campaign_of(cfg["run_id"])', '            self.tl["campaign"] = c3.CAMPAIGN', 'test_c4'),
 ("c4: the busy check reads r110-c3's ledger", 'r110/candidate.py', 'campaign=c3.campaign_of(cfg.get("run_id")) or c3.CAMPAIGN)', 'campaign=c3.CAMPAIGN)', 'test_c4'),
 ('gate: an S or a CAP taken as M', 'r110/gate.py', '        if c3.label(m.run_id) not in ("m1", "m2"):', '        if False:', 'test_gate'),
 ("c4: the gate on another CAP than the claim's", 'r110/gate.py', '    if cap_run_id is not None and k.run_id != cap_run_id:\n        raise ValueError(f"the CAP\'s evidence is {k.run_id}\'s, not {cap_run_id}\'s")\n    camp = c3.campaign_of(s1.get("run_id"))', '    if False:\n        raise ValueError(f"the CAP\'s evidence is {k.run_id}\'s, not {cap_run_id}\'s")\n    camp = c3.campaign_of(s1.get("run_id"))', 'test_c4'),
 ("c4: the claim's CAP not passed to the gate", 'r110/campaign.py', '                                  cap_run_id=cap)', '                                  cap_run_id=None)', 'test_c4'),
 ("c4: the recomputed gate's M and CAP not compared", 'r110/campaign.py', '        if again.get(k) != v:', '        if False:', 'test_c4'),
 ("c4: the recomputed gate's M digest not compared", 'r110/campaign.py', '    if c4:\n        want["m_manifest_sha256"]', '    if False:\n        want["m_manifest_sha256"]', 'test_c4'),
 ("acct: the nodes' pending at the base not subtracted", 'r110/accounting.py', '                lb = reclaimed - b["r_c2"] - b["pend"] - RECORDS_PER_OBJECT * gens - rc', '                lb = reclaimed - b["r_c2"] - RECORDS_PER_OBJECT * gens - rc', 'test_accounting'),
 ("acct: reconciliation's removals not subtracted", 'r110/accounting.py', '                lb = reclaimed - b["r_c2"] - b["pend"] - RECORDS_PER_OBJECT * gens - rc', '                lb = reclaimed - b["r_c2"] - b["pend"] - RECORDS_PER_OBJECT * gens', 'test_accounting'),
 ("acct: the snapshot's queue not subtracted", 'r110/accounting.py', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e + f', '                gens = x["pending"] + e + f', 'test_accounting'),
 ("acct: the snapshot's pending not subtracted", 'r110/accounting.py', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e + f', '                gens = max(0, x["retired"] - x["shardless"] - k) + e + f', 'test_accounting'),
 ("acct: the load's events not subtracted", 'r110/accounting.py', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e + f', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + f', 'test_accounting'),
 ('acct: the counted failures not subtracted', 'r110/accounting.py', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e + f', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e', 'test_accounting'),
 ("acct: the cohort's deletes taken from the queue unproven", 'r110/accounting.py', '            if before and before[-1][2] == "PUT" and before[-1][3] == "ack":', '            if True:', 'test_accounting'),
 ('acct: a reclaim pass across the base taken as over', 'r110/accounting.py', 'pred=lambda v: v == 0 or v * 1000 > s_max + DELTA_MS)', 'pred=lambda v: True)', 'test_accounting'),
 ("acct: the base's count read with the running mark", 'r110/accounting.py', '        c2 = None if c is None else self.ctl.first_started_after(c[1], RECLAIMED)', '        c2 = c', 'test_accounting'),
 ('acct: a reconcile pass still running taken as over', 'r110/accounting.py', '                                         pred=lambda v: v == 0 or v * 1000 > t_r + DELTA_MS)', '                                         pred=lambda v: True)', 'test_accounting'),
 ('acct: events without an outcome dropped', 'r110/accounting.py', '            self.ev_intent.append(t)\n', '            if at is not None:\n                self.ev_intent.append(t)\n', 'test_accounting'),
 ('acct: overwrites not counted', 'r110/accounting.py', '            if res == 1 and seen[k] or res == 0:', '            if res == 0:', 'test_accounting'),
 ('acct: other deletes not counted', 'r110/accounting.py', '                if r["op_id"] not in mine and res not in ("refused", "not-sent"):', '                if False:', 'test_accounting'),
 ("acct: failures counted only from the snapshot's end", 'r110/accounting.py', '                f = f_end - self._failures_before(b0)', '                f = 0', 'test_accounting'),
 ("acct: a follower's snapshot taken", 'r110/accounting.py', '            if all(k in v for k in SNAP.values()) and v.get(LEADER, {}).get("value") == 1:', '            if all(k in v for k in SNAP.values()):', 'test_accounting'),
 ('acct: a truncated snapshot taken', 'r110/accounting.py', '                if x["finished"] > 0 and x["truncated"] == 0:', '                if x["finished"] > 0:', 'test_accounting'),
 ('acct: a snapshot after the base taken', 'r110/accounting.py', '        snaps = [x for x in self.snaps if x["finished"] * 1000 + DELTA_MS <= s_min]', '        snaps = list(self.snaps)', 'test_accounting'),
 ('acct: a repair or migration not checked', 'r110/accounting.py', '                    return None, parts, f"{n}: {why} (a repair or migration)"', '                    pass', 'test_accounting'),
 ('acct: no reconcile pass logged taken', 'r110/accounting.py', '        if why is None and not (passes and passes[-1][1] > passes[0][1]):', '        if False:', 'test_accounting'),
 ("acct: the log's samples not ok taken", 'r110/accounting.py', '        if why is None and any(t0 <= en <= t1 and st != "ok" for en, st in self.log.statuses):', '        if False:', 'test_accounting'),
 ('acct: errors over the span not checked', 'r110/accounting.py', '            why = why or self._constant(rows, key, t0, te)', '            why = why', 'test_accounting'),
 ('acct: a gateway restart or reset not checked', 'r110/accounting.py', '        for k in FAILURES:\n            why = self._monotone(self.gw, k, self.first_gw, r[1])', '        for k in ():\n            why = self._monotone(self.gw, k, self.first_gw, r[1])', 'test_accounting'),
 ("acct: the count's reset not checked", 'r110/accounting.py', '        why = self._monotone(self.ctl, RECLAIMED, t0, t)', '        why = None', 'test_accounting'),
 ('acct: a smoke ledger missing taken', 'r110/accounting.py', '        if ledgers is None or any(x is None for x in ledgers):', '        if ledgers is None:', 'test_accounting'),
 ('cap acct: the bound not taken for P1 and P2', 'r110/cap.py', '    if accounted(cfg) and name in ACCT_PHASES:', '    if False:', 'test_cap_accounting'),
 ("cap acct: the rate on the count's rise", 'r110/cap.py', '    out["drain_rate_records_per_s"] = need / w if w > 0 else None', '    out["drain_rate_records_per_s"] = got_parts["reclaimed_since_c2"] / w if w > 0 else None', 'test_cap_accounting'),
 ("cap acct: P1's refusal rule dropped", 'r110/cap.py', '    if name in REFUSAL_FREE:\n        probs += refusal_problems(ix, tl, gateways, name, stages, base_ms, t_end, iv, gap)', '    if False:\n        probs += refusal_problems(ix, tl, gateways, name, stages, base_ms, t_end, iv, gap)', 'test_cap_accounting'),
 ('cap acct: the replay not labelled', 'r110/cap.py', '        out = {"label": DIAGNOSTIC, **out, "gate": None, "analysis": {"label": DIAGNOSTIC, **a}}', '        pass', 'test_cap_accounting'),
 ("cap acct: cohort_accounting outside r110-c5's CAP runs taken", 'r110/campaign.py', '    if not acct and "cohort_accounting" in cfg:', '    if False:', 'test_cap_accounting'),
 ('cap acct: its families not sampled', 'r110/remote.py', '            gw_fams = gw_fams + [f for f in accounting.GATEWAY_FAMILIES if f not in gw_fams]', '            pass', 'test_cap_accounting'),
 ("acct: an unknown outcome's time trusted", 'r110/accounting.py', '            if res not in ("ack", "refused", "not-sent"):\n                at = None', '            if False:\n                at = None', 'test_accounting'),
 ('acct: K credits after an unresolved attempt', 'r110/accounting.py', '            if any(x[1] is None or x[1] > start or x[3] not in ("ack", "refused", "not-sent") for x in h[:k]):', '            if any(x[1] is None or x[1] > start for x in h[:k]):', 'test_accounting'),
 ('acct: K credits after an attempt still running', 'r110/accounting.py', '            if any(x[1] is None or x[1] > start or x[3] not in ("ack", "refused", "not-sent") for x in h[:k]):', '            if any(x[3] not in ("ack", "refused", "not-sent") for x in h[:k]):', 'test_accounting'),
 ('acct: K credits a key of another ledger', 'r110/accounting.py', 'if r.get("op_id") in cohort and r.get("key") not in keys0}', 'if r.get("op_id") in cohort}', 'test_accounting'),
 ('acct: events subtracted before they can be counted only', 'r110/accounting.py', '        t_e = t - (self.grace_s + earliest_reclaim_s(self.cfg)) * 1000 + DELTA_MS', '        t_e = t + 10 ** 9', 'test_accounting'),
 ('acct: the shardless count not subtracted', 'r110/accounting.py', '                gens = max(0, x["retired"] - x["shardless"] - k) + x["pending"] + e + f', '                gens = max(0, x["retired"] - k) + x["pending"] + e + f', 'test_accounting'),
 ('c5: run IDs beyond the plan', 'r110/campaign.py', 'RUN_ID5 = re.compile(r"r110-c5-(m[12]|cap[12]|s1)-', 'RUN_ID5 = re.compile(r"r110-c5-(m[123]|cap[123]|s[123])-', 'test_c5'),
 ('c5: m2 after a Complete m1', 'r110/campaign.py', '        if (verdict(entries, by["m1"]) if "m1" in by else None) in (None, COMPLETE):', '        if (verdict(entries, by["m1"]) if "m1" in by else None) in (None,):', 'test_c5'),
 ('c5: CAP1 without a Complete M', 'r110/campaign.py', '        if not m_done:\n            raise Refused("CAP1 needs', '        if False:\n            raise Refused("CAP1 needs', 'test_c5'),
 ('c5: M1 taken for M when M2 ran', 'r110/campaign.py', '    return by.get("m2") or by.get("m1")', '    return by.get("m1")', 'test_c5'),
 ('c5: CAP2 after a Complete CAP1', 'r110/campaign.py', '        if v1 is None or (v1 == COMPLETE and camp not in C6_RULES):', '        if v1 is None:', 'test_c5'),
 ('c5: S1 without a Complete CAP', 'r110/campaign.py', '        if not [x for x in ("cap1", "cap2") if x in by and verdict(entries, by[x]) == COMPLETE]:', '        if False:', 'test_c5'),
 ('c5: S1 without a Complete M', 'r110/campaign.py', '        if not m_done:\n            raise Refused("S1 needs', '        if False:\n            raise Refused("S1 needs', 'test_c5'),
 ("c5: the gate's CAP not the Complete one", 'r110/campaign.py', '        cap = (done[-1] if campaign_of(run_id) in C6_RULES else done[0]) if done else None', '        cap = by.get("cap1")', 'test_c5'),
 ('c5: cohort_accounting not required on a CAP', 'r110/campaign.py', '    if acct and cfg.get("cohort_accounting") != ACCT_REVISION:', '    if False:', 'test_c5'),
 ("c5: the approval's cohort_accounting not checked", 'r110/campaign.py', '    if accounted_run(cfg["run_id"]) != ("cohort_accounting" in a) \\', '    if False \\', 'test_c5'),
 ("c5: reruns by r110-c3's table", 'r110/campaign.py', '    return PREVIOUS5 if campaign_of(run_id) in OWN_M else PREVIOUS', '    return PREVIOUS', 'test_c5'),
 ("c5: a rerun of another campaign's run", 'r110/campaign.py', '        if label(r["previous_run_id"]) != prev[lb] or campaign_of(r["previous_run_id"]) != camp:', '        if label(r["previous_run_id"]) != prev[lb]:', 'test_c5'),
 ('c5: an M after a CAP', 'r110/campaign.py', '        if any(x in by for x in ("cap1", "cap2", "s1")):\n            raise Refused("no M after a CAP or S run")', '        if False:\n            raise Refused("no M after a CAP or S run")', 'test_c5'),
 ("c5: a CAP's scale not checked at its claim", 'r110/campaign.py', '        if campaign_of(rid) in OWN_M and kind(rid) == CAP:\n            check_c5_scale(entries, cfg)', '        if False:\n            check_c5_scale(entries, cfg)', 'test_c5'),
 ('c5: a CAP at another R_b claimed', 'r110/campaign.py', '    if cfg["settings"].get("r_b") != r_b:', '    if False:', 'test_c5'),
 ("c5: M's result not the recorded one", 'r110/campaign.py', '    if m.result_sha256 != result_sha256:', '    if False:', 'test_c5'),
 ('c5: campaign_revision in a configuration', 'r110/campaign.py', '        if camp in OWN_M and "campaign_revision" in cfg:', '        if False:', 'test_c5'),
 ('c5: the gate without a Complete M', 'r110/campaign.py', '        if m is None or verdict(entries, m) != COMPLETE:\n            raise Refused("the gate takes a Complete M of the campaign")', '        if False:\n            raise Refused("the gate takes a Complete M of the campaign")', 'test_c5'),
 ('c5: not judged as amended', 'r110/judge.py', 'AMENDED = (CAMPAIGN, "r110-c3", "r110-rh", "r110-c4", "r110-c5", "r110-c6", "r110-c7", "r110-l")', 'AMENDED = (CAMPAIGN, "r110-c3", "r110-rh", "r110-c4", "r110-c6", "r110-c7", "r110-l")', 'test_c5'),
 ('c5: the gate record without the plan record', 'r110/gate.py', '        {"campaign_record": c3.campaign_record(camp)} if camp in c3.OWN_M else {}', '        {}', 'test_c5'),
 ('c5: the gate on a CAP at another R_b', 'r110/gate.py', '    ok4 = None if sv is None else all(ss.get(x) == sv[x] for x in c3.s_fractions(camp)) and cap_r_b == r_b', '    ok4 = None if sv is None else all(ss.get(x) == sv[x] for x in c3.s_fractions(camp))', 'test_c5'),
 ('c5: a snapshot read before the wait taken', 'r110/driver.py', '        if leader != 1 or snap["started"] is None or snap["started"] * 1000 <= t \\', '        if leader != 1 or snap["started"] is None \\', 'test_c5'),
 ('c5: a snapshot finished after the wait taken as fresh', 'r110/driver.py', '        if leader != 1 or snap["started"] is None or snap["started"] * 1000 <= t \\', '        if leader != 1 or snap["finished"] is None or snap["finished"] * 1000 <= t \\', 'test_c5'),
 ("c5: a follower's snapshot taken", 'r110/driver.py', '        if leader != 1 or snap["started"] is None or snap["started"] * 1000 <= t \\', '        if snap["started"] is None or snap["started"] * 1000 <= t \\', 'test_c5'),
 ('c5: a snapshot with generations outstanding taken', 'r110/driver.py', '                or any(snap[k] != 0 for k in ("retired", "pending", "truncated")):', '                or False:', 'test_c5'),
 ('c5: point 0 without the snapshot', 'r110/driver.py', 'self._sampled_after(s, t0) and self._snapshot_quiet(s, t0)):', 'self._sampled_after(s, t0)):', 'test_c5'),
 ('c5: point 1 without the snapshot', 'r110/driver.py', 'self._sampled_after(s, t1) and self._snapshot_quiet(s, t1)):', 'self._sampled_after(s, t1)):', 'test_c5'),
 ('c5: point 2 without the snapshot', 'r110/driver.py', 'self._sampled_after(s, t2) and self._snapshot_quiet(s, t2)):', 'self._sampled_after(s, t2)):', 'test_c5'),
 ("c5: the point's snapshot not recorded", 'r110/driver.py', '            p["gc_snapshot"] = dict(self._snapshot_at)', '            pass', 'test_c5'),
 ('c5: the snapshot read across samples', 'r110/driver.py', '                  and x.get("status") in ("ok", "partial") and all(k in x["values"] for k in want)), None)', '                  and x.get("status") in ("ok", "partial") and any(k in x["values"] for k in want)), None)', 'test_c5'),
 ('c5: a stale snapshot sample taken', 'r110/driver.py', '        if x is not None and self.host_ms() - x["ended_wall_ms"] > 2 * self.iv_ms:', '        if False:', 'test_c5'),
 ("c5: the gate on another campaign's M", 'r110/gate.py', '        if c3.label(m.run_id) not in ("m1", "m2") or c3.campaign_of(m.run_id) != camp:', '        if c3.label(m.run_id) not in ("m1", "m2"):', 'test_c5'),
 ('c5: the gate on a CAP outside the revision', 'r110/gate.py', '        if c3.campaign_of(k.run_id) == camp and not cap.accounted(k.cfg):', '        if False:', 'test_c5'),
 ('c5: the gate without the smoke ledgers', 'r110/gate.py', '                      smoke=accounting.read_smoke(k.dir) if cap.accounted(k.cfg) else None)', '                      smoke=None)', 'test_c5'),
 ("c5: the bound's families not sampled by every run", 'r110/remote.py', '                or c3.campaign_of(self.cfg["run_id"]) in c3.OWN_M:', '                or False:', 'test_c5'),
 ("c5: M's points without the snapshot", 'r110/driver.py', '        if c3.campaign_of(self.cfg["run_id"]) not in c3.OWN_M:\n            return True', '        if True:\n            return True', 'test_c5'),
 ('c6: stage4_order not required', 'r110/campaign.py', '    if order is not None and cfg.get("stage4_order") != order:', '    if False:', 'test_c6'),
 ('c6: stage4_order taken elsewhere', 'r110/campaign.py', '    if order is None and "stage4_order" in cfg:', '    if False:', 'test_c6'),
 ('c6: D1 at 3/20', 'r110/campaign.py', 'S_FRACTIONS_BY_CAMPAIGN = {c: dict(S_FRACTIONS, d1=fractions.Fraction(3, 40)) for c in C6_RULES}', 'S_FRACTIONS_BY_CAMPAIGN = {c: dict(S_FRACTIONS) for c in C6_RULES}', 'test_c6'),
 ('c6: S without the cohort accounting', 'r110/campaign.py', '(camp in C6_RULES + (CAMPAIGN_L,) and k in S_KINDS)', '(camp in C6_RULES + (CAMPAIGN_L,) and k == CAP)', 'test_c6'),
 ("c6: CAP2's check skipped at its claim", 'r110/campaign.py', '        if campaign_of(rid) in C6_RULES and lb == "cap2":\n            check_c6_cap2(entries)', '        if False:\n            check_c6_cap2(entries)', 'test_c6'),
 ('c6: CAP2 after a CAP1 whose row 13a passed', 'r110/campaign.py', '    if any(rows[n] != "PASS" for n in ("11", "13", "14", "churn")) or rows["13a"] not in ("FAIL", "NOT EVALUABLE"):', '    if any(rows[n] != "PASS" for n in ("11", "13", "14", "churn")) or rows["13a"] == "PASS":', 'test_c6'),
 ('c6: CAP2 after a CAP1 with another row not passed', 'r110/campaign.py', '    if any(rows[n] != "PASS" for n in ("11", "13", "14", "churn")) or rows["13a"] not in ("FAIL", "NOT EVALUABLE"):', '    if rows["13a"] not in ("FAIL", "NOT EVALUABLE"):', 'test_c6'),
 ("c6: CAP1's result not the ledger's", 'r110/campaign.py', '    if k.result_sha256 != sha:\n        raise Refused("CAP1\'s result.json', '    if False:\n        raise Refused("CAP1\'s result.json', 'test_c6'),
 ("c6: CAP1's evidence not checked as refusal-first", 'r110/campaign.py', '    if k.run_id != c1 or not cap.accounted(k.cfg) or k.cfg.get("stage4_order") != cap.REFUSAL_FIRST \\\n            or not cap.refusal_first(k.tl):', '    if k.run_id != c1:', 'test_c6'),
 ("c6: CAP1's smoke ledgers not read", 'r110/campaign.py', 'smoke=accounting.read_smoke(k.dir) if cap.accounted(k.cfg) else None), k.tl, k.cfg)', 'smoke=None), k.tl, k.cfg)', 'test_c6'),
 ("c6: S1's gate on the first Complete CAP", 'r110/campaign.py', '        cap = (done[-1] if campaign_of(run_id) in C6_RULES else done[0]) if done else None', '        cap = done[0] if done else None', 'test_c6'),
 ("c6: the gate's CAP row without the order and row 13a", 'r110/gate.py', '        valid = valid and k.cfg.get("stage4_order") == order and cap.refusal_first(k.tl) and r13a == PASS', '        valid = valid and k.cfg.get("stage4_order") == order', 'test_c6'),
 ("c6: the gate's CAP row without row 13a", 'r110/gate.py', '        valid = valid and k.cfg.get("stage4_order") == order and cap.refusal_first(k.tl) and r13a == PASS', '        valid = valid and k.cfg.get("stage4_order") == order and cap.refusal_first(k.tl)', 'test_c6'),
 ('closure: RC credited back for an early reading', 'r110/accounting.py', '            rc = max(0, rc_end - b["l0"])', '            rc = rc_end - b["l0"]', 'test_accounting'),
 ('closure: RC capped after the closure too', 'r110/accounting.py', '            if self.closure is not None and t <= self.closure["t_ms"]:', '            if self.closure is not None:', 'test_accounting'),
 ("closure: the fence checked from the controller's first sample", 'r110/accounting.py', '                why = why or self._constant(self.ctl, key, t_first, t_q)', '                why = why or self._constant(self.ctl, key, t0, t_q)', 'test_accounting'),
 ("closure: a proven retirement before the controller's samples taken", 'r110/accounting.py', '        if t_first < t0:', '        if False:', 'test_accounting'),
 ('closure: the configured retention not checked', 'r110/accounting.py', '        if not self.cfg["settings"].get("reclaim_retention_secs", 0) > 0:', '        if False:', 'test_accounting'),
 ('closure: keys of another ledger proven', 'r110/accounting.py', '            proven += proven_retired(recs, set().union(*(k for j, k in enumerate(keys) if j != i)))', '            proven += proven_retired(recs)', 'test_accounting'),
 ('closure: R going back ignored', 'r110/accounting.py', '            why = self._monotone(self.ctl, RECLAIMED, t0, t_q) \\', '            why = None \\', 'test_accounting'),
 ('closure: a controller restart ignored', 'r110/accounting.py', '                or self._monotone(self.proc["controller"], "cpu_seconds", t0, t_q)', '                or None', 'test_accounting'),
 ('closure: the quarantine log not checked', 'r110/accounting.py', '                for key in MOVED + (QUARANTINED, QUARANTINE_LOG, DAMAGED, RETENTION):', '                for key in MOVED + (QUARANTINED, DAMAGED):', 'test_accounting'),
 ("closure: a node's retention 0 from the start taken", 'r110/accounting.py', '                why = why or (f"{n}: {RETENTION} not above 0" if v and not v[0][1] > 0 else None)', '                why = why or None', 'test_accounting'),
 ('closure: nodes not deferring from the start taken', 'r110/accounting.py', '            why = why or (f"{CLOSURE_CONSTANT[-1]} not 0" if v and v[0][1] != 0 else None)', '            why = why or None', 'test_accounting'),
 ('closure: the count read straight after the node reads', 'r110/accounting.py', '            read = over and self.ctl.first_started_after(over[1], RECLAIMED)', '            read = self.ctl.first_started_after(s_max, RECLAIMED)', 'test_accounting'),
 ("rejudge: another campaign's or kind's run taken", 'r110/campaign.py', '    if campaign_of(run_id) != CAMPAIGN6 or kind(run_id) != CAP:\n        raise Refused(f"rejudge: {CAMPAIGN6}\'s CAP runs only")', '    if False:\n        raise Refused(f"rejudge: {CAMPAIGN6}\'s CAP runs only")', 'test_c6'),
 ('rejudge: re-judged twice', 'r110/campaign.py', '    if len(vs) != 1 or vs[0].get("outcome") != INCOMPLETE', '    if not vs or vs[0].get("outcome") != INCOMPLETE', 'test_c6'),
 ('rejudge: an edited result.json taken', 'r110/campaign.py', '    if _sha(raw) != vs[0]["result_sha256"] or res.get("outcome") != INCOMPLETE:', '    if res.get("outcome") != INCOMPLETE:', 'test_c6'),
 ('rejudge: an incomplete collection taken', 'r110/campaign.py', '    if man.get("complete") is not True or man.get("incomplete") or man.get("errors") or man.get("run_id") != run_id:', '    if man.get("run_id") != run_id:', 'test_c6'),
 ('rejudge: a log still capped taken', 'r110/campaign.py', '        if x.get("capped") is not False or x.get("saved_from") != 0 or x.get("verified") is not True \\', '        if x.get("verified") is not True \\', 'test_c6'),
 ('rejudge: the saved copy not hashed', 'r110/campaign.py', '        if _sha(whole) != x["sha256"] or len(whole) != x["size"]:', '        if len(whole) != x["size"]:', 'test_c6'),
 ('rejudge: the capped copy not compared', 'r110/campaign.py', '        if not copies or any(len(c) != n or not whole.endswith(c) for c in copies):', '        if not copies:', 'test_c6'),
 ("rejudge: the judge's analysis not compared", 'r110/campaign.py', '    if again.get("outcome") != COMPLETE or again.get("missing") != [] or norm(rest(again)) != norm(rest(res)):', '    if again.get("outcome") != COMPLETE or again.get("missing") != []:', 'test_c6'),
 ('rejudge: verdict reads result.json for a re-judged run', 'r110/campaign.py', '    name = REJUDGED_FILE if "rejudge" in v and campaign_of(run_id) == CAMPAIGN6 else "result.json"', '    name = "result.json"', 'test_c6'),
 ('rejudge: the gate takes any re-judged file', 'r110/gate.py', '                    or (again.get("rejudged") or {}).get("from_result_sha256") != self.result_sha256:', '                    or False:', 'test_c6'),
 ('c6: CAP2 and S1 without the collection limits', 'r110/driver.py', '            and not (collect_kw.get("log_cap", 0) >= least[0] and collect_kw.get("total_cap", 0) >= least[1]):', '            and not (collect_kw.get("log_cap", 0) >= least[0]):', 'test_c6'),
 ('c7: the closure on CAP2 and S1 only', 'r110/campaign.py', '    if camp in (CAMPAIGN7, CAMPAIGN_L):\n        return kind(run_id) in S_KINDS', '    if False:\n        return kind(run_id) in S_KINDS', 'test_c7'),
 ('c7: CAP2 only after a CAP1 not Complete', 'r110/campaign.py', '        if v1 is None or (v1 == COMPLETE and camp not in C6_RULES):', '        if v1 is None or (v1 == COMPLETE and camp != CAMPAIGN6):', 'test_c7'),
 ('c7: FoundationDB without the trace limit', 'r110/remote.py', '        return ["--maxlogssize", c3.fdb_max_logs(self.cfg)] if c3.observed_run(self.cfg["run_id"]) else []', '        return []', 'test_c7'),
 ('c7: the trace limit not in the identity', 'r110/remote.py', '        expect = {"fdb": ["fdbserver", "-p", f"{addr}:{p[\'fdb\']}", *self.fdb_trace_args()],', '        expect = {"fdb": ["fdbserver", "-p", f"{addr}:{p[\'fdb\']}"],', 'test_c7'),
 ('c7: the preflight does not ask for the trace limit', 'r110/remote.py', '                + (["fdb_maxlogssize"] if c3.observed_run(self.cfg["run_id"]) else [])', '                + []', 'test_c7'),
 ('c7: the trace limit always found', 'r110/remote.py', '            c["fdb_maxlogssize"] = {"ok": logs not in ("", "0"), "value": c3.fdb_max_logs(self.cfg)}', '            c["fdb_maxlogssize"] = {"ok": True, "value": c3.fdb_max_logs(self.cfg)}', 'test_c7'),
 ('c7: hostio never started', 'r110/driver.py', '        if not c3.observed_run(self.cfg["run_id"]):\n            return\n        try:\n            self.hostio', '        if True:\n            return\n        try:\n            self.hostio', 'test_c7'),
 ('c7: hostio on every campaign', 'r110/driver.py', '        if not c3.observed_run(self.cfg["run_id"]):\n            return\n        try:\n            self.hostio', '        if False:\n            return\n        try:\n            self.hostio', 'test_c7'),
 ('c7: a failing observation ends the result', 'r110/driver.py', '                                                                  self.tl, tuple(self.c.gateways()))\n            except Exception as e:', '                                                                  self.tl, tuple(self.c.gateways()))\n            except KeyError as e:', 'test_c7'),
 ("c7: the traces' total limit at r110-c6's", 'r110/campaign.py', '    if observed_run(run_id):\n        return (MIN_LOG_CAP, MIN_LOG_TOTAL7)', '    if False:\n        return (MIN_LOG_CAP, MIN_LOG_TOTAL7)', 'test_c7'),
 ("c7: the collection's default deadline", 'r110/driver.py', '        collect_kw.setdefault("deadline_s", c3.COLLECT_S7)', '        pass', 'test_c7'),
 ('c7: hostio not stopped', 'r110/driver.py', '        try:\n            res = self.hostio.stop()', '        try:\n            res = {}', 'test_c7'),
 ('c7: a stop that raises ends the finish', 'r110/driver.py', '            res = self.hostio.stop()\n        except Exception as e:', '            res = self.hostio.stop()\n        except ZeroDivisionError as e:', 'test_c7'),
 ('c7: hostio stopped after the collection', 'r110/driver.py', '        self.stop_hostio()\n        parts = {}', '        parts = {}', 'test_c7'),
 ('c7: a finish cut short leaves the sessions', 'r110/driver.py', "            try:\n                self.finish()\n            finally:\n                # A finish cut short never leaves the hosts' sessions running.\n                self.stop_hostio()", '            self.finish()', 'test_c7'),
 ("c7: hostio started outside the run's try", 'r110/driver.py', '        try:\n            self.start_hostio()\n            for st in stages(self.cfg):', '        self.start_hostio()\n        try:\n            for st in stages(self.cfg):', 'test_c7'),
 ('hostio: a session whose script failed not kept', 'r110/hostio.py', '                self.procs[host] = p\n                p.stdin.write(SCRIPT.encode())\n                p.stdin.close()', '                p.stdin.write(SCRIPT.encode())\n                p.stdin.close()\n                self.procs[host] = p', 'test_c7'),
 ('hostio: stopped sessions stopped again', 'r110/hostio.py', '        procs, self.procs = self.procs, {}', '        procs = self.procs', 'test_c7'),
 ('hostio: samples outside stage 6 taken', 'r110/hostio.py', '            for t, v in judge.series(samples or [], g, key, s6["start_ms"], s6["end_ms"]):', '            for t, v in judge.series(samples or [], g, key):', 'test_c7'),
 ("hostio: the controller's state not read", 'r110/hostio.py', '        for g in list(gateways) + ["controller"]:\n            key = "arca_controller_backpressure_state"', '        for g in list(gateways):\n            key = "arca_controller_backpressure_state"', 'test_c7'),
 ('hostio: warning taken as above it', 'r110/hostio.py', '                if v <= WARNING:\n                    continue', '                if v < WARNING:\n                    continue', 'test_c7'),
 ('hostio: a session not stopped', 'r110/hostio.py', '            if p.poll() is None:\n                p.terminate()', '            if False:\n                p.terminate()', 'test_c7'),
 ('hostio: one host only', 'r110/hostio.py', '        for host in sorted(self.cfg["hosts"]):\n            try:', '        for host in sorted(self.cfg["hosts"])[:1]:\n            try:', 'test_c7'),
 ('hostio: the script not sent', 'r110/hostio.py', '                p.stdin.write(SCRIPT.encode())', '                p.stdin.write(b"")', 'test_c7'),
 ('hostio: the script never ends', 'r110/hostio.py', 'while time.monotonic() - t0 < max_s and os.getppid() == parent and written < max_bytes:', 'while os.getppid() == parent and written < max_bytes:', 'test_c7'),
 ('hostio: the script unbounded', 'r110/hostio.py', 'while time.monotonic() - t0 < max_s and os.getppid() == parent and written < max_bytes:', 'while time.monotonic() - t0 < max_s and os.getppid() == parent:', 'test_c7'),
 ('hostio: a broken output ignored', 'r110/hostio.py', '    except (OSError, ValueError):\n        break', '    except (OSError, ValueError):\n        pass', 'test_c7'),
 ('hostio: await not against the median', 'r110/hostio.py', '        if (med is not None and r[2] is not None and r[2] > factor * med) or', '        if (med is not None and r[2] is not None and r[2] > med) or', 'test_c7'),
 ('hostio: a stuck disk not seen', 'r110/hostio.py', ' or (r[3] == 0 and r[4] > 0 and r[5] >= 0.5):', ':', 'test_c7'),
 ('hostio: an idle disk taken for stuck', 'r110/hostio.py', ' or (r[3] == 0 and r[4] > 0 and r[5] >= 0.5):', ' or (r[3] == 0):', 'test_c7'),
 ('hostio: short intervals kept', 'r110/hostio.py', '        if end - start < min_s * 1000:\n            continue', '        if False:\n            continue', 'test_c7'),
 ('hostio: slow seconds never merged', 'r110/hostio.py', '        if cur is not None and i - cur[1] <= gap + 1:', '        if cur is not None and i - cur[1] <= 1:', 'test_c7'),
 ('hostio: distant slow seconds merged', 'r110/hostio.py', '        if cur is not None and i - cur[1] <= gap + 1:', '        if cur is not None:', 'test_c7'),
 ('hostio: iowait from the wrong field', 'r110/hostio.py', '        iowait = 100.0 * cpu[4] / tot if tot else None', '        iowait = 100.0 * cpu[3] / tot if tot else None', 'test_c7'),
 ("rejudge: the result's failures not the collection's", 'r110/campaign.py', '    if res.get("evidence_failures") != fails:', '    if False:', 'test_c6'),
 ("rejudge: an entry of the collection's list not a capped log", 'r110/campaign.py', '    if not items or not all(items) or set(he) != {"complete", "attempt", "files", "incomplete"} \\', '    if not items or set(he) != {"complete", "attempt", "files", "incomplete"} \\', 'test_c6'),
 ('rejudge: a collection error or unconfirmed writers taken', 'r110/campaign.py', '    if not items or not all(items) or set(he) != {"complete", "attempt", "files", "incomplete"} \\', '    if not items or not all(items) \\', 'test_c6'),
 ('rejudge: a finding taken', 'r110/campaign.py', '    if res.get("findings") != [] or res.get("stop") is not None \\', '    if res.get("stop") is not None \\', 'test_c6'),
 ('rejudge: something else missing taken', 'r110/campaign.py', '            or res.get("missing") != ["evidence: " + "; ".join(fails)[:300]]:', '            or False:', 'test_c6'),
 ('rejudge: a Complete line re-judged', 'r110/campaign.py', '    if len(vs) != 1 or vs[0].get("outcome") != INCOMPLETE or not vs[0].get("result_sha256") or "closed" in vs[0]:', '    if len(vs) != 1 or not vs[0].get("result_sha256") or "closed" in vs[0]:', 'test_c6'),
 ('rejudge: a closed line re-judged', 'r110/campaign.py', '    if len(vs) != 1 or vs[0].get("outcome") != INCOMPLETE or not vs[0].get("result_sha256") or "closed" in vs[0]:', '    if len(vs) != 1 or vs[0].get("outcome") != INCOMPLETE or not vs[0].get("result_sha256"):', 'test_c6'),
 ("rejudge: another run's configuration taken", 'r110/campaign.py', '    if cfg.get("run_id") != run_id:', '    if False:', 'test_c6'),
 ('rejudge: the saved hash not compared', 'r110/campaign.py', '                or x.get("saved_sha256") != x.get("sha256") or x.get("saved_bytes") != x.get("size") \\', '                or False \\', 'test_c6'),
 ('rejudge: a log no longer than its cap taken', 'r110/campaign.py', '                or not x.get("size", 0) > n:', '                or False:', 'test_c6'),
 ('rejudge: other bytes there taken', 'r110/campaign.py', '                if f.read() != data:', '                if False:', 'test_c6'),
 ("rejudge: the gate takes another campaign's file", 'r110/gate.py', '            if c3.campaign_of(self.cfg["run_id"]) != c3.CAMPAIGN6 or c3.kind(self.cfg["run_id"]) != c3.CAP \\', '            if False \\', 'test_c6'),
 ("rejudge: verdict reads the file for another campaign's line", 'r110/campaign.py', '    name = REJUDGED_FILE if "rejudge" in v and campaign_of(run_id) == CAMPAIGN6 else "result.json"', '    name = REJUDGED_FILE if "rejudge" in v else "result.json"', 'test_c6'),
 ('c6: the collection limits for every run', 'r110/driver.py', '    if a.command in ("run", "collect", "teardown") and least is not None \\', '    if a.command in ("run", "collect", "teardown") \\', 'test_c6'),
 ("gate: S1's local dir under another parent taken", 'r110/gate.py', '    return os.path.dirname(s1_dir) == os.path.dirname(k_dir) and r is not None \\', '    return r is not None \\', 'test_gate'),
 ("gate: CAP2's local dir as its own mount taken", 'r110/gate.py', '        and isinstance(mount, str) and os.path.normpath(mount) != k_dir', '        and isinstance(mount, str)', 'test_gate'),
 ("gate: CAP2's reading of another path taken", 'r110/gate.py', '        and isinstance(r.get("path"), str) and os.path.normpath(r["path"]) == k_dir \\', '        and True \\', 'test_gate'),
 ('gate: a relative local dir taken', 'r110/gate.py', '    if not (isinstance(s1_dir, str) and isinstance(k_dir, str) and os.path.isabs(s1_dir) and os.path.isabs(k_dir)):', '    if not (isinstance(s1_dir, str) and isinstance(k_dir, str)):', 'test_gate'),
 ("gate: S1's local dir never compared", 'r110/gate.py', '            or not _local_dir_read(s1.get("local_dir"), kc.get("local_dir"), rs) \\', '            or False \\', 'test_gate'),
 ('closure: a queue not empty taken', 'r110/accounting.py', '            if x["started"] * 1000 - DELTA_MS < last_ack or x["retired"] or x["pending"]:', '            if x["started"] * 1000 - DELTA_MS < last_ack:', 'test_accounting'),
 ("closure: nodes' pending records not read", 'r110/accounting.py', '            if any(r is None or r[2][PENDING]["value"] != 0 for r in reads):', '            if any(r is None for r in reads):', 'test_accounting'),
 ('closure: reclaim errors ignored', 'r110/accounting.py', '            for key in CONSTANT + CLOSURE_CONSTANT:', '            for key in CONSTANT:', 'test_accounting'),
 ('closure: a quarantined record from the start', 'r110/accounting.py', '                    why = why or (f"{n}: {key} not 0" if v and v[0][1] != 0 else None)', '                    why = why or None', 'test_accounting'),
 ('closure: a node restart ignored', 'r110/accounting.py', '                why = why or (f"proc-{n}: {w}" if w else None)', '                why = why or None', 'test_accounting'),
 ('closure: a count below the proven records taken', 'r110/accounting.py', '            if r_q < g:', '            if False:', 'test_accounting'),
 ('closure: an unknown PUT before a delete proves it', 'r110/accounting.py', '            if end is None or res not in ("ack", "refused", "not-sent"):\n                break', '            if end is None:\n                break', 'test_accounting'),
 ('closure: a delete while its PUT runs proves it', 'r110/accounting.py', '            if op != "DELETE" or res != "ack" or any(x[5] > start for x in h[:k]):', '            if op != "DELETE" or res != "ack":', 'test_accounting'),
 ('closure: a second delete proves another generation', 'r110/accounting.py', '            if before and before[-1][3] == "PUT" and before[-1][4] == "ack":\n                out.append((start, end))', '            if before:\n                out.append((start, end))', 'test_accounting'),
 ('c6: cohort_closure not required', 'r110/campaign.py', '    if closed and cfg.get("cohort_closure") != CLOSURE_REVISION:', '    if False:', 'test_c6'),
 ('c6: cohort_closure taken elsewhere', 'r110/campaign.py', '    if not closed and "cohort_closure" in cfg:', '    if False:', 'test_c6'),
 ("c6: the approval's cohort_closure not checked", 'r110/campaign.py', '    if closure_run(cfg["run_id"]) != ("cohort_closure" in a) \\', '    if False \\', 'test_c6'),
 ('l: the run IDs not parsed', 'r110/campaign.py', '           CAMPAIGN_L: RUN_ID_L}', '           }', 'test_l'),
 ('l: a CAP2 run ID', 'r110/campaign.py', 'RUN_ID_L = re.compile(r"r110-l-(lm[12]|lcap1|l1)-', 'RUN_ID_L = re.compile(r"r110-l-(lm[12]|lcap[12]|l1)-', 'test_l'),
 ('l: the label as written', 'r110/campaign.py', '        return camp, (lb if named or camp != CAMPAIGN_L else L_LABELS[lb])', '        return camp, lb', 'test_l'),
 ('l: the name as the kind', 'r110/campaign.py', '    return _parse(run_id, named=True)[1]', '    return _parse(run_id)[1]', 'test_l'),
 ("l: not its own M's slots", 'r110/campaign.py', 'OWN_M = (CAMPAIGN5, CAMPAIGN6, CAMPAIGN7, CAMPAIGN_L)', 'OWN_M = (CAMPAIGN5, CAMPAIGN6, CAMPAIGN7)', 'test_l'),
 ('l: not observed', 'r110/campaign.py', 'OBSERVED = (CAMPAIGN7, CAMPAIGN_L)', 'OBSERVED = (CAMPAIGN7,)', 'test_l'),
 ('l: stage 4 not refusal-first', 'r110/campaign.py', ', CAMPAIGN_L: "refusal-first"}', '}', 'test_l'),
 ('l: no plan record', 'r110/campaign.py', '            CAMPAIGN_L: L_RECORD}.get(camp)', '            }.get(camp)', 'test_l'),
 ('l: not accounted', 'r110/campaign.py', '(camp in C6_RULES + (CAMPAIGN_L,) and k in S_KINDS)', '(camp in C6_RULES and k in S_KINDS)', 'test_l'),
 ('l: no closure', 'r110/campaign.py', '    if camp in (CAMPAIGN7, CAMPAIGN_L):\n        return kind(run_id) in S_KINDS', '    if camp in (CAMPAIGN7,):\n        return kind(run_id) in S_KINDS', 'test_l'),
 ('l: D1 at 3/40', 'r110/campaign.py', 'S_FRACTIONS_BY_CAMPAIGN[CAMPAIGN_L] = dict(S_FRACTIONS, d1=fractions.Fraction(3, 80))', 'S_FRACTIONS_BY_CAMPAIGN[CAMPAIGN_L] = dict(S_FRACTIONS, d1=fractions.Fraction(3, 40))', 'test_l'),
 ('l: validated without its own values', 'r110/campaign.py', '    if campaign_of(rid) == CAMPAIGN_L:\n        _validate_l(cfg, k, error)\n', '    if False:\n        _validate_l(cfg, k, error)\n', 'test_l'),
 ("l: the approval by its kind's label", 'r110/campaign.py', '    lb, camp = run_name(cfg["run_id"]), campaign_of(cfg["run_id"])', '    lb, camp = label(cfg["run_id"]), campaign_of(cfg["run_id"])', 'test_l'),
 ("l: the approval's name kept after the check", 'r110/campaign.py', '    # From here on r110-l\'s run by its kind of run (``L_LABELS``).\n    lb = label(cfg["run_id"])\n', '', 'test_l'),
 ('l: five slots in an approval', 'r110/campaign.py', '    if camp == CAMPAIGN_L:\n        top = L_MAX_RUNS\n', '', 'test_l'),
 ('l: five slots in the ledger', 'r110/campaign.py', '    top = L_MAX_RUNS if camp == CAMPAIGN_L else C5_MAX_RUNS', '    top = C5_MAX_RUNS', 'test_l'),
 ('l: an r110-l live process not seen', 'r110/candidate.py', 'r"r110-(c[0-9]+|l)-"', 'r"r110-(c[0-9]+)-"', 'test_c3_binary'),
 ("l: S's gate on r110-l's L1", 'r110/gate.py', '    if c3.campaign_of(s1.get("run_id")) == c3.CAMPAIGN_L:\n        # r110-l\'s gate is ``evaluate_l``', "    if False:\n        # r110-l's gate is ``evaluate_l``", 'test_l_gate'),
 ("L-T4: a PUT step's keys scanned per key", 'r110/load.py', '                    for k in s["keys"]:\n                        self.live_order.setdefault(k)', '                    for k in s["keys"]:\n                        if k not in list(self.live_order):\n                            self.live_order.setdefault(k)', 'test_load'),
 ("L-T4: a PUT step's keys not live", 'r110/load.py', '                    for k in s["keys"]:\n                        self.live_order.setdefault(k)', '                    for k in s["keys"][:1]:\n                        self.live_order.setdefault(k)', 'test_load'),
 ("L-T4: the churn's acknowledged key not live", 'r110/load.py', '                        if put == "ack":\n                            self.live_order.setdefault(k)', '                        if False:\n                            self.live_order.setdefault(k)', 'test_load'),
 ('L-T4: the churn deletes the newest key', 'r110/load.py', 'old = next((key for key in self.live_order if key not in self.protected), None)', 'old = next((key for key in reversed(self.live_order) if key not in self.protected), None)', 'test_load'),
 ("L-T4: the churn's deleted key kept live", 'r110/load.py', '                            del self.live_order[old]\n', '                            pass\n', 'test_load'),
 ("L-T4: a step's deleted keys kept live", 'r110/load.py', '                            self.live_order.pop(k, None)\n', '                            pass\n', 'test_load'),
 ('L-T5: the verification in one part', 'r110/load.py', '            parts = max(1, math.ceil(len(self._keys) / VERIFY_PART_KEYS))', '            parts = 1', 'test_load'),
 ("L-T5: one part's keys counted", 'r110/load.py', '            results["keys"] += len(state)', '            results["keys"] = len(state)', 'test_load'),
 ('L-T5: may exist never cleared', 'r110/load.py', '            self._keys[key] &= ~1\n', '            pass\n', 'test_load'),
 ('L-T5: a version not kept', 'r110/load.py', '                self._keys[key] = version << 1 | e & 1', '                self._keys[key] = 1 << 1 | e & 1', 'test_load'),
 ('L-T5: a version loses may exist', 'r110/load.py', '                self._keys[key] = version << 1 | e & 1', '                self._keys[key] = version << 1', 'test_load'),
 ("L-T5: a key's lock kept", 'r110/load.py', '                if not entry[1]:\n                    del self._key_locks[key]', '                if False:\n                    del self._key_locks[key]', 'test_load'),
 ("L-T5: a key's lock shared too early", 'r110/load.py', '            entry[1] += 1\n', '', 'test_load'),
 ('L-T5: a corrupt line before the end taken', 'r110/ledger.py', '                if f"{zlib.crc32(body.encode()):08x}" != crc:\n                    raise ValueError("crc")\n                json.loads(body)', '                json.loads(body)', 'test_load'),
 ('L-T5: a line that is not JSON taken', 'r110/ledger.py', '                    raise ValueError("crc")\n                json.loads(body)\n', '                    raise ValueError("crc")\n', 'test_load'),
 ('L-T5: a torn tail taken as a line', 'r110/ledger.py', '            if not raw.endswith(b"\\n"):\n                torn = raw.decode(errors="replace")\n                break', '            if False:\n                torn = raw.decode(errors="replace")\n                break', 'test_load'),
 ('L-T5: the size not kept', 'r110/ledger.py', '            if size is not None and end + len(raw) > size:', '            if False:', 'test_load'),
 ('L-T5: lines after the end read', 'r110/ledger.py', '                    if pos > end:\n                        break', '                    if False:\n                        break', 'test_load'),
 ('L-T5: a key in another part', 'r110/ledger.py', '                            j = part_of(r["key"], parts)', '                            j = 0', 'test_load'),
 ('L-T5: outcomes not joined', 'r110/ledger.py', '                        j = open_.pop((int(o.group(1)), int(a.group(1))), None) if a and o else None', '                        j = None', 'test_load'),
 ('L-T5: deletes not read', 'r110/ledger.py', '                        if not (_WRITE[0] in raw or _WRITE[1] in raw):', '                        if not _WRITE[0] in raw:', 'test_load'),
 ("L-T5: a part's files kept", 'r110/ledger.py', '            os.remove(name)\n            yield', '            yield', 'test_load'),
 ('L-T5: the work directory kept', 'r110/ledger.py', '        os.rmdir(workdir)', '        pass', 'test_load'),
 ("L-T6: LM's deletes at S's rate", 'r110/driver.py', '        r = self.run_step({"kind": "delete", "keys": keys, "rate": c3.step_rate(self.cfg, "m"), "stage": "5"},', '        r = self.run_step({"kind": "delete", "keys": keys, "rate": 20, "stage": "5"},', 'test_l'),
 ("L-T6: stage 5's drain sent at S's rate", 'r110/driver.py', '            if not self.run_step({"kind": "delete", "keys": keys, "rate": c3.step_rate(self.cfg, "drain"),', '            if not self.run_step({"kind": "delete", "keys": keys, "rate": 20,', 'test_l'),
 ("L-T6: stage 5's tail sent at S's rate", 'r110/driver.py', '{"kind": "delete", "keys": probes, "rate": c3.step_rate(self.cfg, "drain"),', '{"kind": "delete", "keys": probes, "rate": 20,', 'test_l'),
 ("L-T6: L's guard without its floor", 'r110/guard.py', ' "r110-l-m": (10, 20),\n               "r110-l-s": (10, 20)}', '}', 'test_l'),
 ("L-T6: L0's ceiling raised", 'r110/campaign.py', '"s_ceilings": {"l0": 660_000,', '"s_ceilings": {"l0": 700_000,', 'test_l'),
 ("L-T6: D19's end not checked", 'r110/campaign.py', '    if now + datetime.timedelta(seconds=duration_s) > end:', '    if False:', 'test_l'),
 ('L-T6: D19 without the collection', 'r110/driver.py', '        why = c3.start_problem(cfg["run_id"], now, duration) if a.command == "run" else None', '        why = c3.start_problem(cfg["run_id"], now) if a.command == "run" else None', 'test_l'),
 ("L-T6: the trace limit above the directory's cap", 'r110/campaign.py', '        if n > cfg["stop_rules"]["fdb_dir_cap_bytes"]:', '        if False:', 'test_l'),
 ("L-T6: L's allotment not pinned", 'r110/campaign.py', '"settings": {"allotment_bytes": 8 * GIB}, "r_b_band"', '"settings": {}, "r_b_band"', 'test_l'),
 ("L-T6: r110-l on S's values", 'r110/campaign.py', '    return SCALES.get(camp, SCALE_S)', '    return SCALE_S', 'test_l'),
 ("L-T6: the band's top not kept", 'r110/campaign.py', '"r_b_band": (850_000, 1_100_000)', '"r_b_band": (850_000, 1_200_000)', 'test_l'),
 ("L-T6: L's live ceiling not kept", 'r110/campaign.py', '    if out["max_live"] > sc["live_ceiling"]:', '    if False:', 'test_l'),
 ("L-T6: LM's work unbounded", 'r110/campaign.py', '        if s["m_fill1"] + 1 + s["m_fill2"] > objects or churn > s["m_delete"] or s["m_delete"] + churn > deletes:', '        if False:', 'test_l'),
 ("L-T6: LM on r110-c3's limits", 'r110/campaign.py', '        return f"{CAMPAIGN_L}-{\'m\' if kind(run_id) == \'m\' else \'s\'}"', '        return f"{CAMPAIGN}-{\'m\' if kind(run_id) == \'m\' else \'s\'}"', 'test_l'),
 ("L-T6: L's stage maxima not the plan's", 'r110/campaign.py', '    return REHEARSAL_STAGE_MAX_S if rehearsal(run_id) else scale(campaign_of(run_id))["stage_max_s"]', '    return REHEARSAL_STAGE_MAX_S if rehearsal(run_id) else STAGE_MAX_S', 'test_l'),
 ("L-T6: L's run maximum not the plan's", 'r110/campaign.py', '    return scale(campaign_of(cfg["run_id"]))["run_max_s"][kind(cfg["run_id"])]', '    return RUN_MAX_S[kind(cfg["run_id"])]', 'test_l'),
 ("L-T6: L's test directories at S's extra", 'r110/campaign.py', '    extra = sc["test_dir_extra"]', '    extra = TEST_DIR_EXTRA', 'test_l'),
 ("L-T6: L's FoundationDB memory not pinned", 'r110/campaign.py', '        if cfg.get(name) != v:\n            error(f"{name}: {v} (r110-l-plan.md §6)")', '        pass', 'test_l'),
 ('L-T6: any trace limit', 'r110/campaign.py', '        if n is None or not lo <= n <= hi:', '        if n is None:', 'test_l'),
 ("L-T6: LM's trace limit configurable", 'r110/campaign.py', '    elif "fdb_max_logs" in cfg:\n', '    elif False:\n', 'test_l'),
 ("L-T6: L1 on LM's trace limit", 'r110/campaign.py', '    if campaign_of(rid) == CAMPAIGN_L and kind(rid) in S_KINDS:\n        return cfg["fdb_max_logs"]', '    if False:\n        return cfg["fdb_max_logs"]', 'test_l'),
 ('L-T6: the planned attempts unchecked', 'r110/campaign.py', '    if want > cfg["limits"]["max_attempts"]:', '    if False:', 'test_l'),
 ('L-T6: the planned attempts without the churn', 'r110/campaign.py', '    base = SMOKE_ATTEMPTS + 3 * churn + run_max_s(cfg) // BASELINE_INTERVAL_S', '    base = SMOKE_ATTEMPTS + run_max_s(cfg) // BASELINE_INTERVAL_S', 'test_l'),
 ('L-T6: the planned attempts without the verification', 'r110/campaign.py', '    return keys + s["m_delete"] + keys + base', '    return keys + s["m_delete"] + base', 'test_l'),
 ('L-T6: the planned attempts without stage 4', 'r110/campaign.py', '        return 3 * s["l0"] + 3 * s["stage4_max_new"] - s["l1"] + HOLD_ATTEMPTS', '        return 3 * s["l0"] + s["stage4_max_new"] - s["l1"] + HOLD_ATTEMPTS', 'test_l'),
 ("L-T6: the fill at S's rate", 'r110/campaign.py', '"rates": {"fill": 100, "d1": 100,', '"rates": {"fill": 20, "d1": 100,', 'test_l'),
 ("L-T6: the refusal's fill at L's full rate", 'r110/campaign.py', '"d1": 100, "refused": 50,', '"d1": 100, "refused": 100,', 'test_l'),
 ("L-T6: stage 3's fill rate a literal", 'r110/driver.py', '{"kind": "put", "keys": l0, "rate": c3.step_rate(cfg, "fill")}', '{"kind": "put", "keys": l0, "rate": 20}', 'test_l'),
 ("L-T6: D1's rate a literal", 'r110/driver.py', '{"kind": "delete", "keys": d1, "rate": c3.step_rate(cfg, "d1")}', '{"kind": "delete", "keys": d1, "rate": 20}', 'test_l'),
 ("L-T6: the refusal's fill rate a literal", 'r110/driver.py', '                    "rate": c3.step_rate(cfg, "refused"),', '                    "rate": 10,', 'test_l'),
 ("L-T6: stage 5's rate a literal", 'r110/driver.py', '                    "rate": c3.step_rate(cfg, "drain")}]},', '                    "rate": 20}]},', 'test_l'),
 ("L-T6: M's rate a literal", 'r110/driver.py', '    s, rate = cfg["settings"], c3.step_rate(cfg, "m")', '    s, rate = cfg["settings"], 20', 'test_l'),
 ('L-T6: a run outside D19 started', 'r110/driver.py', '        why = c3.start_problem(cfg["run_id"], now, duration) if a.command == "run" else None', '        why = None', 'test_l'),
 ("L-T6: D19's window open at its end", 'r110/campaign.py', '    if not first <= now <= last:', '    if not first <= now <= last + datetime.timedelta(seconds=59):', 'test_l'),
 ('L-T6: D19 in local time', 'r110/campaign.py', '    now = now.astimezone(datetime.timezone.utc)\n', '', 'test_l'),
 ("L-T8b: CAP's limits S's for LCAP1", 'r110/cap.py', '    return L_LIMITS if c3.campaign_of(run_id) == c3.CAMPAIGN_L else LIMITS', '    return LIMITS', 'test_l_gate'),
 ("L-T8b: LCAP1's stage 5 at S's 9,000 s", 'r110/cap.py', 'L_LIMITS = dict(LIMITS, stage5=c3.SCALE_L["stage_max_s"]["5"],', 'L_LIMITS = dict(LIMITS, stage5=9000,', 'test_l_gate'),
 ("L-T8b: L1's gate a CAP not accounted", 'r110/gate.py', 'c3.label(k.run_id) != "cap1" or not cap.accounted(k.cfg):', 'c3.label(k.run_id) != "cap1":', 'test_l_gate'),
 ("L-T8b: row 4 without LCAP1's R_b", 'r110/gate.py', '                         and cap_r_b == T["r_b"]))', '                         ))', 'test_l_gate'),
 ('L-T8b: LCAP1 valid not refusal-first', 'r110/gate.py', ' \\\n        and cap.refusal_first(k.tl)\n', '\n', 'test_l_gate'),
 ('L-T8b: LCAP1 valid not Complete', 'r110/gate.py', '    valid = kres.get("outcome") == c3.COMPLETE and kres.get("kind") == c3.CAP and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES) and k.cfg.get("stage4_order")', '    valid = kres.get("kind") == c3.CAP and kres.get("judged") is False \\\n        and all(rep[p]["evaluable"] for p in cap.PHASES) and k.cfg.get("stage4_order")', 'test_l_gate'),
 ("L-T8b: LCAP1's traces always known", 'r110/gate.py', '    k_traces = to20(kt) if _known(kt) and kt <= TRACE_KNOWN_SHARE * k_logs else None', '    k_traces = to20(kt) if _known(kt) else None', 'test_l_gate'),
 ("L-T8b: row 6 LM's data only", 'r110/gate.py', '    data, traces = _max(T["data"], k_data), _max(T["traces"], k_traces)', '    data, traces = T["data"], _max(T["traces"], k_traces)', 'test_l_gate'),
 ("L-T8b: row 6 LM's traces only", 'r110/gate.py', '    data, traces = _max(T["data"], k_data), _max(T["traces"], k_traces)', '    data, traces = _max(T["data"], k_data), T["traces"]', 'test_l_gate'),
 ("L-T8b: B3 LM's only", 'r110/gate.py', '    ev = _max(T["ev"], to20(k.run_bytes))', '    ev = T["ev"]', 'test_l_gate'),
 ("L-T8b: E without LCAP1's hostio", 'r110/gate.py', 'to20(k.operator_bytes // 2 + sum(hio.values()))', 'to20(k.operator_bytes // 2)', 'test_l_gate'),
 ("L-T8b: E LM's only", 'r110/gate.py', '    evc = _max(T["evc"], k_all)', '    evc = T["evc"]', 'test_l_gate'),
 ('L-T8b: E not to 20 h', 'r110/gate.py', '    to20 = lambda x: x * L_HOURS / k_h if _known(x) else None  # noqa: E731', '    to20 = lambda x: x if _known(x) else None  # noqa: E731', 'test_l_gate'),
 ("L-T8b: row 7 without LCAP1's peak", 'r110/gate.py', 'max(dirs_peak + ev, allot + fdb + ev)', 'allot + fdb + ev', 'test_l_gate'),
 ('L-T8b: row 8 on B3', 'r110/gate.py', '    r8 = floors(m, k, l1, identity, evc)', '    r8 = floors(m, k, l1, identity, ev)', 'test_l_gate'),
 ('L-T8b: row 9 without its values', 'r110/gate.py', '        all(v >= c3.ROOT_PREFLIGHT_PCT for v in pct.values())), value=pct', '        True), value=pct', 'test_l_gate'),
 ('L-T8b: row 9 a contradiction taken', 'r110/gate.py', '        pct[roles[role]] = None if len(seen) > 1 or None in shares else min(shares)', '        pct[roles[role]] = None if None in shares else min(shares)', 'test_l_gate'),
 ('L-T8b: row 9 the larger share', 'r110/gate.py', '        pct[roles[role]] = None if len(seen) > 1 or None in shares else min(shares)', '        pct[roles[role]] = None if len(seen) > 1 or None in shares else max(shares)', 'test_l_gate'),
 ("L-T8b: row 10 LM's only", 'r110/gate.py', '    mem = _max(T["mem"], k_mem)', '    mem = T["mem"]', 'test_l_gate'),
 ("L-T8b: row 10 without LCAP1's available memory", 'r110/gate.py', '    avail = list(T["avail"]) + [first[0][1] if first else None,', '    avail = list(T["avail"]) + [T["avail"][0],', 'test_l_gate'),
 ("L-T8b: stage 5 without LCAP1's P2", 'r110/gate.py', '        t_m = dict(T["t"], **{"5": max(T["t"]["5"], a5)})', '        t_m = dict(T["t"])', 'test_l_gate'),
 ("L-T8b: the stages LM's only", 'r110/gate.py', '    stages = None if None in (t_m, t_k) else {x: max(t_m[x], t_k[x]) for x in "1234567"}', '    stages = None if None in (t_m, t_k) else dict(t_m)', 'test_l_gate'),
 ("L-T8b: the stages LCAP1's only", 'r110/gate.py', '    stages = None if None in (t_m, t_k) else {x: max(t_m[x], t_k[x]) for x in "1234567"}', '    stages = None if None in (t_m, t_k) else dict(t_k)', 'test_l_gate'),
 ("L-T8b: cap.gate's 11 not read", 'r110/gate.py', '        and total + DRAIN_S + c3.COLLECT_S7 <= window and c11 == PASS)', '        and total + DRAIN_S + c3.COLLECT_S7 <= window)', 'test_l_gate'),
 ("L-T8b: L1's run time ignored", 'r110/gate.py', '    run_lim = min(L_HOURS * 3600, c3.run_max_s(l1), (l1.get("limits") or {}).get("run_seconds", L_HOURS * 3600))', '    run_lim = min(L_HOURS * 3600, c3.run_max_s(l1))', 'test_l_gate'),
 ("L-T8b: the churn without LM's", 'r110/gate.py', 'PASS if k_churn == PASS and m_churn else FAIL', 'PASS if k_churn == PASS else FAIL', 'test_l_gate'),
 ("L-T8b: B1 without L1's limit", 'r110/gate.py', '    att = max(T["att"], k.intents())', '    att = 0', 'test_l_gate'),
 ("L-T8b: OP LM's only", 'r110/gate.py', '    op = _max(T["op"], ko)', '    op = T["op"]', 'test_l_gate'),
 ('L-T8b: L1 met with a row missing', 'r110/gate.py', '"verdict": MET if [r["n"] for r in rows] == list(L_ORDER) and all(', '"verdict": MET if all(', 'test_l_gate'),
 ('L-T8b: L1 claimed without its gate', 'r110/campaign.py', '            check_gate_l(entries, approval, rid, cfg)\n', '            pass\n', 'test_l_gate'),
 ("L-T8b: L1 on S's gate", 'r110/campaign.py', '        if lb == "s1" and campaign_of(rid) != CAMPAIGN_L:\n', '        if lb == "s1":\n', 'test_l_gate'),
 ("L-T8b: L1's gate without a Complete LCAP1", 'r110/campaign.py', '        if rid is None or verdict(entries, rid) != COMPLETE or sha.get(rid) is None:', '        if rid is None or sha.get(rid) is None:', 'test_l_gate'),
 ("L-T8b: LCAP1's result not the approval's", 'r110/campaign.py', '    if sha[k] != approval.get("cap_result_sha256"):\n        raise Refused("cap_result_sha256: not LCAP1', '    if False:\n        raise Refused("cap_result_sha256: not LCAP1', 'test_l_gate'),
 ("L-T8b: L1's record unhashed", 'r110/campaign.py', '    if _sha(raw) != approval.get("gate_record_sha256"):\n        raise Refused("gate_record_sha256: the gate after', '    if False:\n        raise Refused("gate_record_sha256: the gate after', 'test_l_gate'),
 ("L-T8b: L1's record not met taken", 'r110/campaign.py', 'any(r.get("result") != "PASS" for r in rows) or rec.get("verdict") != "MET" \\\n            or rec.get("gate") != gate.L_GATE:', 'False \\\n            or rec.get("gate") != gate.L_GATE:', 'test_l_gate'),
 ("L-T8b: L1's record's runs unchecked", 'r110/campaign.py', '    for key, v in (("s1_run_id", run_id), ("s1_config_sha256", approval.get("config_sha256")), ("m_run_id", m),', '    for key, v in (("m_run_id", m),', 'test_l_gate'),
 ("L-T8b: L1's mapping unhashed", 'r110/campaign.py', '    if _sha(ident_raw) != ident.get("sha256"):', '    if False:', 'test_l_gate'),
 ("L-T8b: L1's gate not computed again", 'r110/campaign.py', '    if norm(again) != norm(rec):\n        raise Refused("the gate after LCAP1', '    if False:\n        raise Refused("the gate after LCAP1', 'test_l_gate'),
 ("L-T8b: the claim's memory unchecked", 'r110/campaign.py', '    if peak > gate.OPERATOR_MAX:', '    if False:', 'test_l_gate'),
 ("L-T8b: the claim's memory at its limit refused", 'r110/campaign.py', '    if peak > gate.OPERATOR_MAX:', '    if peak >= gate.OPERATOR_MAX:', 'test_l_gate'),
 ("L-T8b: LCAP1's claim without its memory", 'r110/campaign.py', '    check_own_memory("the check before LCAP1")\n', '', 'test_l_gate'),
 ("L-T8b: L1's claim without its memory", 'r110/campaign.py', '    check_own_memory("the gate after LCAP1")\n', '', 'test_l_gate'),
 ("L-T8b: the command line on S's gate", 'r110/gate.py', '    if c3.campaign_of(s1.get("run_id")) == c3.CAMPAIGN_L:\n        # r110-l\'s L1: the gate after LCAP1', "    if False:\n        # r110-l's L1: the gate after LCAP1", 'test_l_gate'),
 ('L-T8b: row 7 a bad directory reading skipped', 'r110/gate.py', '    for at_ms, _ in k.ix.rows("controller") if all(_peak(k, x, "allocated_bytes") is not None for x in nodes_k) \\\n            else ():', '    for at_ms, _ in k.ix.rows("controller"):', 'test_l_gate'),
 ('L-T8b: a bad sample skipped', 'r110/gate.py', '    return max(xs) if xs and _known(*xs) else None', '    return max((x for x in xs if _known(x)), default=None)', 'test_l_gate'),
 ('L-T8b: a stage ending before its start', 'r110/gate.py', '           and k.tl[x]["end_ms"] >= k.tl[x]["start_ms"] for x in "1234567"):', '           for x in "1234567"):', 'test_l_gate'),
 ('L-T8b: B2 always met', 'r110/gate.py', '    rows.append(row("B2", "PUT bytes within L\'s limit", _ok(pb <= lim["max_body_bytes"])', '    rows.append(row("B2", "PUT bytes within L\'s limit", _ok(True)', 'test_l_gate'),
 ('L-T8b: LCAP1 valid in another order', 'r110/gate.py', ' and k.cfg.get("stage4_order") == c3.stage4_order(k.run_id) \\\n', ' \\\n', 'test_l_gate'),
 ("L-T8b: L1's stage maxima unchecked", 'r110/gate.py', '        all(stages[x] <= mx[x] for x in stages) and total <= run_lim\n', '        total <= run_lim\n', 'test_l_gate'),
 ("L-T8b: L1's D19 window unchecked", 'r110/gate.py', '        and total + DRAIN_S + c3.COLLECT_S7 <= window and c11 == PASS)', '        and c11 == PASS)', 'test_l_gate'),
 ("L-T8b: L1's total LM's only", 'r110/gate.py', '    total = None if stages is None else max(sum(t_m.values()) + TRANSITIONS_S, k_h * 3600 + 2 * add)\n    w = c3', '    total = None if stages is None else sum(t_m.values()) + TRANSITIONS_S\n    w = c3', 'test_l_gate'),
 ("L-T8b: L1's row 7 without 46 GiB", 'r110/gate.py', '_ok(None if None in (form, use) else form <= 46 * GIB and use <= sr["max_test_dir_bytes"]),\n                    value={"rows": form, "projected_use": use},\n                    limit={"rows": 46 * GIB, "l1_cap"', '_ok(None if None in (form, use) else use <= sr["max_test_dir_bytes"]),\n                    value={"rows": form, "projected_use": use},\n                    limit={"rows": 46 * GIB, "l1_cap"', 'test_l_gate'),
 ('L-T8b: row 9 one machine for two roles', 'r110/gate.py', '        None if pct is None or last is None or None in pct.values() else', '        None if pct is None or None in pct.values() else', 'test_l_gate'),
 ("L-T8b: row 10 without LCAP1's preflight", 'r110/gate.py', '    avail = list(T["avail"]) + [first[0][1] if first else None, ((((k.preflight or {}).get("checks") or {}).get(\n        f"host {l1[\'host_roles\'][\'HOST_B\']}")) or {}).get("mem_available")]', '    avail = list(T["avail"]) + [first[0][1] if first else None]', 'test_l_gate'),
 ('L-T8b: row 15 an unknown churn passed', 'r110/gate.py', '                    UNKNOWN if k_churn not in (PASS, FAIL) else PASS if k_churn == PASS and m_churn else FAIL,', '                    PASS if k_churn != FAIL and m_churn else FAIL,', 'test_l_gate'),
 ("L-T8b: L1's mapping a relative path", 'r110/campaign.py', '    if not isinstance(ident, dict) or not isinstance(ident.get("path"), str) or not os.path.isabs(ident["path"]):\n        raise Refused("the gate after LCAP1', '    if not isinstance(ident, dict) or not isinstance(ident.get("path"), str):\n        raise Refused("the gate after LCAP1', 'test_l_gate'),
 ('L-T8b: the mapping read again by path', 'r110/campaign.py', '                                ident["path"], ident_raw, cap_run_id=k)', '                                ident["path"], None, cap_run_id=k)', 'test_l_gate'),
 ('L-T8b: the gate on any CAP', 'r110/campaign.py', '                                ident["path"], ident_raw, cap_run_id=k)', '                                ident["path"], ident_raw, cap_run_id=None)', 'test_l_gate'),
 ("L-T8a: hostio's files whichever exist", 'r110/gate.py', '        return {h: os.path.getsize(os.path.join(d, "hostio", f"{h}.jsonl")) for h in sorted(hosts)} or None', '        return {n: os.path.getsize(os.path.join(d, "hostio", n)) for n in os.listdir(os.path.join(d, "hostio"))} or None', 'test_l_gate'),
 ('L-T8a: a value read as known whatever it is', 'r110/gate.py', '    return all(type(x) in (int, float) and math.isfinite(x) and x >= 0 for x in xs)', '    return all(x is not None for x in xs)', 'test_l_gate'),
 ('L-T8a: a negative value known', 'r110/gate.py', '    return all(type(x) in (int, float) and math.isfinite(x) and x >= 0 for x in xs)', '    return all(type(x) in (int, float) and math.isfinite(x) for x in xs)', 'test_l_gate'),
 ("L-T8a: LM's span unchecked", 'r110/gate.py', '    if not _known(m_h) or m_h == 0:', '    if False:', 'test_l_gate'),
 ('L-T8a: the data whatever its value', 'r110/gate.py', '    data = md * distinct / m_objects if _known(md) else None', '    data = None if md is None else md * distinct / m_objects', 'test_l_gate'),
 ("L-T8a: a process's samples unchecked", 'r110/gate.py', '        ok = _known(*a["points"], *ys, *series) and bool(series)', '        ok = None not in (*a["points"], *ys) and bool(series)', 'test_l_gate'),
 ('L-T8a: the sampler whatever its value', 'r110/gate.py', '    samp = max(samp) if samp and _known(*samp) else None', '    samp = max(samp) if samp else None', 'test_l_gate'),
 ("L-T8a: row 7's rows on the configuration", 'r110/gate.py', '    lim7 = 46 * GIB', '    lim7 = allot + c3.FDB_DIR_CAP_MAX + 9 * GIB', 'test_l_gate'),
 ("L-T8a: the configuration's run time ignored", 'r110/gate.py', '    run_lim = min(L_HOURS * 3600, c3.run_max_s(cfg), (cfg.get("limits") or {}).get("run_seconds", L_HOURS * 3600))', '    run_lim = min(L_HOURS * 3600, c3.run_max_s(cfg))', 'test_l_gate'),
 ('L-T8a: the check compares only the rows', 'r110/campaign.py', '    if norm(again) != norm(rec):\n        raise Refused("the check before LCAP1\'s record differs from the check computed again from LM\'s evidence")\n', '    if norm(again["rows"]) != norm(rec["rows"]):\n        raise Refused("the check before LCAP1\'s record differs from the check computed again from LM\'s evidence")\n', 'test_l_gate'),
 ('L-T8a: the rate of retries too', 'r110/gate.py', ' and r.get("kind") == "op")', ')', 'test_l_gate'),
 ("L-T8a: the rate's short tail kept", 'r110/gate.py', '        if not last or secs >= RATE_TAIL_MIN_S:', '        if True:', 'test_l_gate'),
 ('L-T8a: the rate held on average', 'r110/gate.py', '    out, t0, w = [], xs[0], RATE_WINDOW_S * 1000', '    out, t0, w = [], xs[0], 10 ** 12', 'test_l_gate'),
 ('L-T8a: M4 at 90/s', 'r110/gate.py', 'RATE_WINDOW_S, RATE_MIN, RATE_TAIL_MIN_S = 600, 95, 60', 'RATE_WINDOW_S, RATE_MIN, RATE_TAIL_MIN_S = 600, 90, 60', 'test_l_gate'),
 ('L-T8a: M4 without M4 measured', 'r110/gate.py', 'low is None or not (meas.get("M4") or {}).get("measured") else', 'low is None else', 'test_l_gate'),
 ("L-T8a: the line's slope 1->2's only", 'r110/gate.py', '    s = max((y2 - y1) / (x2 - x1), (y1 - y0) / (x1 - x0), 0)', '    s = max((y2 - y1) / (x2 - x1), 0)', 'test_l_gate'),
 ("L-T8a: the line's slope below zero", 'r110/gate.py', '    s = max((y2 - y1) / (x2 - x1), (y1 - y0) / (x1 - x0), 0)', '    s = max((y2 - y1) / (x2 - x1), (y1 - y0) / (x1 - x0))', 'test_l_gate'),
 ('L-T8a: the line from point 2 only', 'r110/gate.py', '    return max(y1 + s * (target - x1), y2 + s * (target - x2))', '    return y2 + s * (target - x2)', 'test_l_gate'),
 ('L-T8a: a process below its peak', 'r110/gate.py', 'value=None if None in (v, pk) else max(v, pk))', 'value=v)', 'test_l_gate'),
 ('L-T8a: the FoundationDB without its cache', 'r110/gate.py', 'sum(vals) + GIB + samp + UNSAMPLED_ALLOWANCE', 'sum(vals) + samp + UNSAMPLED_ALLOWANCE', 'test_l_gate'),
 ('L-T8a: the nodes to L0', 'r110/gate.py', '{"axis": "records", "points": xs, "target": r_b}', '{"axis": "records", "points": xs, "target": L0}', 'test_l_gate'),
 ('L-T8a: the objects to R_b', 'r110/gate.py', '"target": sv["max_live"]}', '"target": r_b}', 'test_l_gate'),
 ("L-T8a: the load to LM's attempts", 'r110/gate.py', '"target": att}', '"target": m.intents()}', 'test_l_gate'),
 ('L-T8a: row 10 on the larger available memory', 'r110/gate.py', '    limit10 = min(avail) - 2 * GIB if _known(*avail) else None\n    rows.append(row("10", "memory at L within HOST_B\'s available memory less 2 GiB", _ok(', '    limit10 = max(avail) - 2 * GIB if _known(*avail) else None\n    rows.append(row("10", "memory at L within HOST_B\'s available memory less 2 GiB", _ok(', 'test_l_gate'),
 ("L-T8a: LM's traces always known", 'r110/gate.py', '    traces_known = _known(mt) and mt <= TRACE_KNOWN_SHARE * m_logs', '    traces_known = _known(mt)', 'test_l_gate'),
 ("L-T8a: LM's traces known to their limit", 'r110/gate.py', 'TRACE_KNOWN_SHARE = 0.9', 'TRACE_KNOWN_SHARE = 1.0', 'test_l_gate'),
 ('L-T8a: row 6 against 6 GiB only', 'r110/gate.py', '    cap6 = min(c3.FDB_DIR_CAP_MAX, sr["fdb_dir_cap_bytes"])\n    rows.append(row("6", "the private FoundationDB x 1.5 within 6 GiB and LCAP1\'s cap",', '    cap6 = c3.FDB_DIR_CAP_MAX\n    rows.append(row("6", "the private FoundationDB x 1.5 within 6 GiB and LCAP1\'s cap",', 'test_l_gate'),
 ('L-T8a: T without the trace limit', 'r110/gate.py', '_ok(None if None in (data, traces) else traces <= max_logs', '_ok(None if None in (data, traces) else True', 'test_l_gate'),
 ("L-T8a: T without the directory's cap", 'r110/gate.py', '                               and data + max_logs <= sr["fdb_dir_cap_bytes"]),', '                               and True),', 'test_l_gate'),
 ("L-T8a: B3 at S's 2 GiB", 'r110/gate.py', '    extra = sc["test_dir_extra"]', '    extra = c3.TEST_DIR_EXTRA', 'test_l_gate'),
 ('L-T8a: the logs by time only', 'r110/gate.py', '    + m.logs_bytes * max(L_HOURS / m_h, att / m9["attempts"]))', '    + m.logs_bytes * L_HOURS / m_h)', 'test_l_gate'),
 ('L-T8a: E without the traces', 'r110/gate.py', 'ev + max_logs + hio_l', 'ev + hio_l', 'test_l_gate'),
 ("L-T8a: E's hostio without the drain", 'r110/gate.py', '(sc["run_max_s"][c3.CAP] + DRAIN_S) / m_s', 'sc["run_max_s"][c3.CAP] / m_s', 'test_l_gate'),
 ('L-T8a: E at 20 GiB', 'r110/gate.py', 'EVIDENCE_CAP = 16 * GIB', 'EVIDENCE_CAP = 20 * GIB', 'test_l_gate'),
 ("L-T8a: row 7's use unchecked", 'r110/gate.py', 'form <= lim7 and use <= sr["max_test_dir_bytes"]', 'form <= lim7', 'test_l_gate'),
 ("L-T8a: stage 5 without LM's chain", 'r110/gate.py', '             "5": max(3 * st5_del / chain, st5_del / rd + 1500) + cap.STAGE5_TAIL_S,', '             "5": st5_del / rd + 1500 + cap.STAGE5_TAIL_S,', 'test_l_gate'),
 ("L-T8a: the refusal's fill at LM's rate", 'r110/gate.py', '        refused = min(r3, c3.step_rate(cfg, "refused"))', '        refused = r3', 'test_l_gate'),
 ("L-T8a: D19's window unchecked", 'r110/gate.py', '                                        and whole <= window),', '                                        ),', 'test_l_gate'),
 ("L-T8a: the configuration's stage maxima ignored", 'r110/gate.py', '    mx = {s: min(v, (cfg.get("stage_max_s") or {}).get(s, v)) for s, v in sc["stage_max_s"].items()}', '    mx = dict(sc["stage_max_s"])', 'test_l_gate'),
 ("L-T8a: L's total unchecked", 'r110/gate.py', ' and total <= run_lim\n                                        and whole <= window),', '\n                                        and whole <= window),', 'test_l_gate'),
 ('L-T8a: the operator by time only', 'r110/gate.py', '    scale_op = max(att / max(1, m.intents()), L_HOURS / m_h)', '    scale_op = L_HOURS / m_h', 'test_l_gate'),
 ('L-T8a: the operator at 2.5 GB', 'r110/gate.py', 'OPERATOR_MAX = 5 * GIB // 2', 'OPERATOR_MAX = 2_500_000_000', 'test_l_gate'),
 ('L-T8a: met with a row missing', 'r110/gate.py', '"verdict": MET if [r["n"] for r in rows] == list(PRE_ORDER) and all(', '"verdict": MET if all(', 'test_l_gate'),
 ("L-T8a: row 4 without LCAP1's R_b", 'r110/gate.py', ' and ss.get("r_b") == r_b\n', '\n', 'test_l_gate'),
 ('L-T8a: row 1 without LM Complete', 'r110/gate.py', 'rows.append(row("1", "LM Complete, M1 to M9 measured", _ok(ok1)', 'rows.append(row("1", "LM Complete, M1 to M9 measured", _ok(True)', 'test_l_gate'),
 ('L-T8a: LCAP1 claimed without its check', 'r110/campaign.py', '            check_pre_lcap1(entries, approval, rid, cfg)\n', '            pass\n', 'test_l_gate'),
 ('L-T8a: L1 claimed', 'r110/campaign.py', '        if campaign_of(rid) == CAMPAIGN_L and lb == "s1":\n', '        if False:\n', 'test_l_gate'),
 ("L-T8a: the check's record unhashed", 'r110/campaign.py', '    if _sha(raw) != approval.get("pre_lcap1_record_sha256"):', '    if False:', 'test_l_gate'),
 ('L-T8a: a record not met taken', 'r110/campaign.py', 'any(r.get("result") != "PASS" for r in rows) or rec.get("verdict") != "MET" \\\n            or rec.get("gate") != gate.PRE_LCAP1:', 'False \\\n            or rec.get("gate") != gate.PRE_LCAP1:', 'test_l_gate'),
 ("L-T8a: the record's run and configuration unchecked", 'r110/campaign.py', '    for k, v in (("lcap1_run_id", run_id), ("lcap1_config_sha256", approval.get("config_sha256")), ("m_run_id", m),', '    for k, v in (("m_run_id", m),', 'test_l_gate'),
 ('L-T8a: the check not computed again', 'r110/campaign.py', '    if norm(again) != norm(rec):\n        raise Refused("the check before LCAP1\'s record differs from the check computed again from LM\'s evidence")\n', '    if False:\n        raise Refused("the check before LCAP1\'s record differs from the check computed again from LM\'s evidence")\n', 'test_l_gate'),
 ('L-T8a: an LM not Complete', 'r110/campaign.py', '    if m is None or verdict(entries, m) != COMPLETE or m_sha is None:\n        raise Refused("the check before LCAP1', '    if m is None or m_sha is None:\n        raise Refused("the check before LCAP1', 'test_l_gate'),
 ("L-T8a: LCAP1's approval without its record", 'r110/campaign.py', '    if camp == CAMPAIGN_L and lb == "cap1":\n        if not (re.fullmatch', '    if False:\n        if not (re.fullmatch', 'test_l_gate'),
 ("L-T8a: the record's fields in another approval", 'r110/campaign.py', '    elif any(x in a for x in PRE_FIELDS):', '    elif False:', 'test_l_gate'),
 ("L-T8a: the operator's memory not recorded", 'r110/driver.py', '            self.result["operator_memory"] = operator_memory(', '            self.result["operator_memory_"] = operator_memory(', 'test_l_gate'),
 ('L-T8a: the operator without the watchdog stopped', 'r110/driver.py', '    waited = isinstance(watchdog, dict) and watchdog.get("verdict") == "stopped"', '    waited = True', 'test_l_gate'),
 ('L-T8a: the operator without its children', 'r110/driver.py', '            "bytes": own + kids if waited else None}', '            "bytes": own if waited else None}', 'test_l_gate'),
 ("L-T5: a key's lock never released", 'r110/load.py', '                entry[1] -= 1\n', '', 'test_load'),
 ("L-T5: a step's keys in the status", 'r110/load.py', '        if current is not None and "keys" in current:', '        if False:', 'test_load'),
 ("L-T5: the operator's lookup keeps the first of a pair", 'r110/ledger.py', '                self._i[-1] = i  # the later record of the pair', '                pass', 'test_ledger_records'),
 ("L-T5: the operator's lookup misses a pair", 'r110/ledger.py', '        return j if j < len(self._k) and self._k[j] == k else None', '        return j if j + 1 < len(self._k) and self._k[j] == k else None', 'test_ledger_records'),
 ("L-T5: of_type skips a chunk's last record", 'r110/ledger.py', '            yield from _decode([lines[i - lo] for i in range(lo, hi) if types[i] == code])', '            yield from _decode([lines[i - lo] for i in range(lo, hi - 1) if types[i] == code])', 'test_ledger_records'),
 ("L-T5: a view grows", 'r110/ledger.py', '        v.__dict__.update(_base=self._base, _n=len(self), _cache={}, _lookups={})', '        v.__dict__.update(_base=self._base, _n=None, _cache={}, _lookups={})', 'test_ledger_records'),
 ("L-T5: ledger.json's separator", 'r110/ledger.py', '                f.write(", ")', '                f.write(",")', 'test_ledger_records'),
 ("L-T5: ledger.json's text after the array kept", 'r110/ledger.py', '        if peek() != "":\n            raise ValueError("ledger.json: text after the array")', '        if False:\n            pass', 'test_ledger_records'),
 ("L-T5: ledger.json's record not an object kept", 'r110/ledger.py', '                if not isinstance(rec, dict):\n                    raise ValueError("ledger.json: a record that is not an object")', '                if False:\n                    pass', 'test_ledger_records'),
 ("L-T5: ledger.json's digest not of every byte", 'r110/ledger.py', '            if sha is not None:\n                sha.update(raw)', '            if sha is not None and len(raw) > 1:\n                sha.update(raw)', 'test_ledger_records'),
 ("L-T5: ledger.json's record limit off", 'r110/ledger.py', '            if len(st["buf"]) > most:', '            if False:', 'test_ledger_records'),
 ("L-T5: the ledger's read offset not kept", 'r110/remote.py', '                self._ledger_off += end', '                self._ledger_off = end', 'test_ledger_records'),
 ("L-T5: the ledger read once a piece", 'r110/remote.py', '                if len(data) < LEDGER_PIECE:\n                    break', '                break', 'test_ledger_records'),
 ("L-T5: a failed read keeps the ledger", 'r110/remote.py', '        except BaseException:\n            self._ledger = None\n            raise', '        except BaseException:\n            raise', 'test_ledger_records'),
 ("L-T5: a rewritten ledger not read again", 'r110/remote.py', '            if not out or out[0] != self._ledger_sha.hexdigest():', '            if not out:', 'test_ledger_records'),
 ("L-T5: the digest of the bytes read not kept", 'r110/remote.py', '                self._ledger_sha.update(data[:end])', '                pass', 'test_ledger_records'),
 ("L-T5: a missing result not raised", 'r110/judge.py', '    ledger_mod.require(records, "outcome", ("result",))', '    pass', 'test_ledger_records'),
 ("L-T5: an intent without its time not raised", 'r110/accounting.py', '        ledger_mod.require(recs, "intent", ("wall_ms", "op_id", "attempt"))', '        ledger_mod.require(recs, "intent", ("op_id", "attempt"))', 'test_ledger_records'),
 ("L-T5: a DELETE without its key not raised", 'r110/cap.py', '        keys.add(_need(its[0][2], "key"))', '        keys.add(its[0][2])', 'test_ledger_records'),
 ("L-T5: a record not an object read as one", 'r110/ledger.py', '        if self._base._plain:\n            yield from', '        if False:\n            yield from', 'test_ledger_records'),
 ("L-T5: a float op_id not found", 'r110/ledger.py', '        if type(o) is not int or type(a) is not int:\n            # A key', '        if False:\n            # A key', 'test_ledger_records'),
 ("L-T5: an op_id beyond the packed range packed", 'r110/ledger.py', '0 <= o < 1 << 59 and 0 <= a <= 7:', '0 <= o and 0 <= a <= 7:', 'test_ledger_records'),
 ("L-T5: m9 counts every record", 'r110/ledger.py', "        return records._base._type[:len(records)].count(_TYPES[t])", "        return len(records)", 'test_ledger_records'),
 ("L-T5: a long ledger.json parsed whole", 'r110/ledger.py', '    if os.path.getsize(path) <= whole:', '    if True:', 'test_ledger_records'),
 ("L-T5: a short ledger.json's digest not kept", 'r110/ledger.py', '        if sha is not None:\n            sha.update(raw)\n        recs', '        recs', 'test_ledger_records'),
 ("L-T5: a short ledger.json's records not checked", 'r110/ledger.py', '        if not all(isinstance(r, dict) for r in recs):', '        if False:', 'test_ledger_records'),
 ("L-T5: the saved ledger not as json.dump", 'r110/common.py', '        if hasattr(obj, "dump_json"):', '        if hasattr(obj, "dump_json") and False:', 'test_ledger_records'),
 ("L-T5: the rehearsal's ledger before the hold not compared", 'r110/driver.py', '                    if (len(records) < offset or any(a != b for a, b in zip(records, before_hold))', '                    if (len(records) < offset', 'test_cap'),
 ("L-T5: the rehearsal's hold reusing an op_id unseen", 'r110/driver.py', '                                 if r.get("op_id") in ids}', '                                 if r.get("op_id") in ids and False}', 'test_cap'),
 # L-T9: r110-l's collection limits, deadline and row C.
 ("L-T9: LCAP1 and L1 at r110-c7's log limits", 'r110/campaign.py', '    if campaign_of(run_id) == CAMPAIGN_L and kind(run_id) in S_KINDS:\n        return (MIN_LOG_CAP_L', '    if False:\n        return (MIN_LOG_CAP_L', 'test_l'),
 ("L-T9: LM at L's log limits", 'r110/campaign.py', 'kind(run_id) in S_KINDS:\n        return (MIN_LOG_CAP_L', 'kind(run_id) in S_KINDS + ("m",):\n        return (MIN_LOG_CAP_L', 'test_l'),
 ("L-T9: L's log cap 1 GiB", 'r110/campaign.py', 'MIN_LOG_CAP_L, MIN_LOG_TOTAL_L = 2 << 30, 10 << 30', 'MIN_LOG_CAP_L, MIN_LOG_TOTAL_L = 1 << 30, 10 << 30', 'test_l'),
 ("L-T9: L's log total 8 GiB", 'r110/campaign.py', 'MIN_LOG_CAP_L, MIN_LOG_TOTAL_L = 2 << 30, 10 << 30', 'MIN_LOG_CAP_L, MIN_LOG_TOTAL_L = 2 << 30, 8 << 30', 'test_l'),
 ("L-T9: L's deadline 3 h", 'r110/campaign.py', 'COLLECT_MAX_L = 5400', 'COLLECT_MAX_L = 10800', 'test_l'),
 ("L-T9: L's evidence root 20 GiB", 'r110/campaign.py', 'EVIDENCE_MIN_FREE_GIB_L = 32', 'EVIDENCE_MIN_FREE_GIB_L = 20', 'test_l'),
 ("L-T9: the evidence root's free space by no campaign", 'r110/campaign.py', '    gib = EVIDENCE_MIN_FREE_GIB_L if campaign_of(run_id) == CAMPAIGN_L else EVIDENCE_MIN_FREE_GIB', '    gib = EVIDENCE_MIN_FREE_GIB', 'test_l'),
 ("L-T9: every campaign's evidence root at 32 GiB", 'r110/campaign.py', '    gib = EVIDENCE_MIN_FREE_GIB_L if campaign_of(run_id) == CAMPAIGN_L else EVIDENCE_MIN_FREE_GIB', '    gib = EVIDENCE_MIN_FREE_GIB_L', 'test_c3_hosts'),
 ("L-T9: no campaign times its collection", 'r110/campaign.py', 'TIMED_COLLECTION = (CAMPAIGN_L,)', 'TIMED_COLLECTION = ()', 'test_l'),
 ("L-T9: T4 at 20 GiB for r110-l", 'r110/remote.py', '            paths.append(("evidence", self.evidence_root, c3.evidence_min_free(self.cfg["run_id"])))', '            paths.append(("evidence", self.evidence_root, c3.EVIDENCE_MIN_FREE_GIB << 30))', 'test_c3_hosts'),
 ("L-T9: row 8's evidence root at 20 GiB for L1", 'r110/gate.py', '"evidence_root": c3.evidence_min_free(s1.get("run_id")) if ev_here else None}', '"evidence_root": c3.EVIDENCE_MIN_FREE_GIB << 30 if ev_here else None}', 'test_l_gate'),
 ("L-T9: the deadline unchecked", 'r110/driver.py', '            and not collect_kw["deadline_s"] <= c3.COLLECT_MAX_L:', '            and False:', 'test_l'),
 ("L-T9: every campaign's deadline at L's maximum", 'r110/driver.py', 'c3.campaign_of(cfg["run_id"]) == c3.CAMPAIGN_L \\\n            and not collect_kw["deadline_s"]', 'True \\\n            and not collect_kw["deadline_s"]', 'test_l'),
 ("L-T9: the collection's time not recorded", 'r110/driver.py', '                self.tl["m9"]["collection"] = collection_time(', '                self.tl["m9"]["collection_"] = collection_time(', 'test_cap'),
 ("L-T9: every campaign's collection timed", 'r110/driver.py', '            if c3.campaign_of(self.cfg["run_id"]) in c3.TIMED_COLLECTION:', '            if True:', 'test_cap'),
 ("L-T9: carried files counted", 'r110/driver.py', '    saved = [f.get("saved_bytes") for f in man.get("files", []) if "link" not in f and "host" not in f]', '    saved = [f.get("saved_bytes") for f in man.get("files", []) if "link" not in f]', 'test_l'),
 ("L-T9: a collection ending before its start timed", 'r110/driver.py', ' and isinstance(t1, int) and t1 >= t0 else None,', ' and isinstance(t1, int) else None,', 'test_l'),
 ("L-T9: a time not an integer taken", 'r110/driver.py', '"seconds": (t1 - t0) / 1000 if isinstance(t0, int) and isinstance(t1, int) and', '"seconds": (t1 - t0) / 1000 if t0 is not None and t1 is not None and', 'test_l'),
 ("L-T9: row C's sizes from a manifest not complete", 'r110/gate.py', '    if manifest_bytes(None, raw)[0] is None:\n        return None\n    files = json.loads(raw)["files"]', '    if False:\n        return None\n    files = json.loads(raw)["files"]', 'test_l_gate'),
 ("L-T9: the traces among the logs", 'r110/gate.py', '    logs = [f["size"] for f in files if f.get("class") == "log" and not f["path"].startswith("fdb/l/")]', '    logs = [f["size"] for f in files if f.get("class") == "log"]', 'test_l_gate'),
 ("L-T9: the logs by their path, not their class", 'r110/gate.py', '    logs = [f["size"] for f in files if f.get("class") == "log" and not f["path"].startswith("fdb/l/")]', '    logs = [f["size"] for f in files if f["path"].startswith("run/logs/")]', 'test_l_gate'),
 ("L-T9: the largest trace file ignored", 'r110/gate.py', '    return {"largest_log": max(ls["largest"] * k, ls["trace_largest"]),', '    return {"largest_log": ls["largest"] * k,', 'test_l_gate'),
 ("L-T9: the total without the traces' limit", 'r110/gate.py', '"logs_total": ls["logs"] * k + max_logs + ls["trace_largest"], "bytes": nbytes,', '"logs_total": ls["logs"] * k + ls["trace_largest"], "bytes": nbytes,', 'test_l_gate'),
 ("L-T9: the total without one trace file", 'r110/gate.py', '"logs_total": ls["logs"] * k + max_logs + ls["trace_largest"], "bytes": nbytes,', '"logs_total": ls["logs"] * k + max_logs, "bytes": nbytes,', 'test_l_gate'),
 ("L-T9: the logs' total not scaled", 'r110/gate.py', '"logs_total": ls["logs"] * k + max_logs + ls["trace_largest"], "bytes": nbytes,', '"logs_total": ls["logs"] + max_logs + ls["trace_largest"], "bytes": nbytes,', 'test_l_gate'),
 ("L-T9: L's bytes with LM's traces scaled", 'r110/gate.py', '    nbytes = (ls["all"] - ls["traces"]) * k + max_logs', '    nbytes = ls["all"] * k + max_logs', 'test_l_gate'),
 ("L-T9: L's bytes without the traces' limit", 'r110/gate.py', '    nbytes = (ls["all"] - ls["traces"]) * k + max_logs', '    nbytes = (ls["all"] - ls["traces"]) * k', 'test_l_gate'),
 ("L-T9: a later attempt timed", 'r110/gate.py', '    timed = type(col.get("attempt")) is int and col["attempt"] == 1 and col.get("complete") is True', '    timed = col.get("complete") is True', 'test_l_gate'),
 ("L-T9: a bool attempt taken as the first", 'r110/gate.py', '    timed = type(col.get("attempt")) is int and col["attempt"] == 1 and', '    timed = col.get("attempt") == 1 and', 'test_l_gate'),
 ("L-T9: a collection of no time taken", 'r110/gate.py', ' and col["seconds"] > 0 and col["bytes"] > 0', ' and col["bytes"] > 0', 'test_l_gate'),
 ("L-T9: row C's sizes not counts of bytes", 'r110/gate.py', '    if any(_bytes(f["size"]) is None for f in files):\n        return None\n', '', 'test_l_gate'),
 ("L-T9: a collection not complete timed", 'r110/gate.py', ' and col["attempt"] == 1 and col.get("complete") is True \\\n', ' and col["attempt"] == 1 \\\n', 'test_l_gate'),
 ("L-T9: a time or bytes not a finite number taken", 'r110/gate.py', '        and _known(col.get("seconds"), col.get("bytes")) and col["seconds"] > 0', '        and col.get("seconds") is not None and col.get("bytes") is not None and col["seconds"] > 0', 'test_l_gate'),
 ("L-T9: row C's log cap at the total", 'r110/gate.py', '    lim = {"largest_log": c3.MIN_LOG_CAP_L, "logs_total"', '    lim = {"largest_log": c3.MIN_LOG_TOTAL_L, "logs_total"', 'test_l_gate'),
 ("L-T9: row C's total larger", 'r110/gate.py', '"logs_total": c3.MIN_LOG_TOTAL_L, "seconds": c3.COLLECT_MAX_L}', '"logs_total": c3.MIN_LOG_TOTAL_L + c3.MIN_LOG_CAP_L, "seconds": c3.COLLECT_MAX_L}', 'test_l_gate'),
 ("L-T9: row C's deadline doubled", 'r110/gate.py', '"logs_total": c3.MIN_LOG_TOTAL_L, "seconds": c3.COLLECT_MAX_L}', '"logs_total": c3.MIN_LOG_TOTAL_L, "seconds": 2 * c3.COLLECT_MAX_L}', 'test_l_gate'),
 ("L-T9: row C unknown met", 'r110/gate.py', '    ok = None if coll is None or any(coll[x] is None for x in lim) else', '    ok = True if coll is None or any(coll[x] is None for x in lim) else', 'test_l_gate'),
 ("L-T9: row C left out of the check before LCAP1", 'r110/gate.py', '    rows.append(_c_row(coll, formula="largest: LM', '    (_c_row(coll, formula="largest: LM', 'test_l_gate'),
 ("L-T9: row C left out of the gate after LCAP1", 'r110/gate.py', '    rows.append(_c_row(coll, formula="the larger', '    (_c_row(coll, formula="the larger', 'test_l_gate'),
 ("L-T9: LM's collection scaled by time only", 'r110/gate.py', '    k9 = None if ev is None else max(L_HOURS / m_h, att / m9["attempts"])', '    k9 = None if ev is None else L_HOURS / m_h', 'test_l_gate'),
 ("L-T9: LCAP1's collection not scaled", 'r110/gate.py', '_collection(k.log_sizes, L_HOURS / k_h, ml, k_col)', '_collection(k.log_sizes, 1, ml, k_col)', 'test_l_gate'),
 ("L-T9: LCAP1's collection at its own trace limit", 'r110/gate.py', '_collection(k.log_sizes, L_HOURS / k_h, ml, k_col)', '_collection(k.log_sizes, L_HOURS / k_h, _parse_size(c3.fdb_max_logs(k.cfg)), k_col)', 'test_l_gate'),
 ("L-T9: LCAP1's collection only", 'r110/gate.py', '    coll = None if None in (lm_coll, k_coll) else {x: _max(lm_coll[x], k_coll[x]) for x in k_coll}', '    coll = k_coll', 'test_l_gate'),
 ("L-T9: LM's collection only", 'r110/gate.py', '    coll = None if None in (lm_coll, k_coll) else {x: _max(lm_coll[x], k_coll[x]) for x in k_coll}', '    coll = lm_coll', 'test_l_gate'),
 # L-T10: the backlog gauge at its cap (200,000) never read as quiet (each
 # site's behaviour test; test_l.GcLimits pins the sites' text besides).
 ("L-T10: the driver's quiet point at the gauge's cap", 'r110/driver.py', '        if g != 0:\n            self._block(f"controller arca_controller_gc_backlog:', '        if g not in (0, 200_000):\n            self._block(f"controller arca_controller_gc_backlog:', 'test_driver'),
 ("L-T10: a CAP base at the gauge's cap", 'r110/cap.py', '    if backlog != 0 or any(p != 0 for p in base_pending.values()):', '    if backlog not in (0, 200_000) or any(p != 0 for p in base_pending.values()):', 'test_cap'),
 ("L-T10: C2's baseline quiet at the gauge's cap", 'r110/judge.py', '    if gc0 > 0:', '    if gc0 > 0 and gc0 != 200_000:', 'test_driver'),
 ("L-T10: an M point at the gauge's cap", 'r110/campaign.py', 'value("controller", "arca_controller_gc_backlog", p) != 0:', 'value("controller", "arca_controller_gc_backlog", p) not in (0, 200_000):', 'test_c3_rb'),
 # L-T13: the 8 GiB allotment judged at S's absolute limits (D11), D20's binary.
 ("L-T13: C4 at the allotment's fraction", 'r110/judge.py', '    a = limits_basis(v)\n    for n in nodes:', '    a = v["allotment_bytes"]\n    for n in nodes:', 'test_l'),
 ("L-T13: C2 at the allocated bytes' fraction", 'r110/judge.py', '(al if basis is None else min(al, basis))', 'al', 'test_l'),
 ("L-T13: S's C2 capped at 1 GiB", 'r110/judge.py', '    basis = None if v.get("limits_basis_bytes") is None else LIMITS_BASIS', '    basis = LIMITS_BASIS', 'test_l'),
 ("L-T13: C2 not checking the combination", 'r110/judge.py', ' below 2 segments: the limit 2 segments, S\'s).\n    limits_basis(v)\n', ' below 2 segments: the limit 2 segments, S\'s).\n', 'test_l'),
 ("L-T13: LM's judge not refusing", 'r110/judge.py', '    measured."""\n    v = dict(VALUES, **(values or {}))\n    limits_basis(v)\n', '    measured."""\n    v = dict(VALUES, **(values or {}))\n', 'test_l'),
 ("L-T13: the basis the allotment", 'r110/judge.py', '        raise ValueError(f"judgement allotment_bytes={got[0]}, limits_basis_bytes={got[1]}: S\'s 1 GiB, or "\n                         f"8 GiB at S\'s limits (L-T13)")\n    return LIMITS_BASIS', '        raise ValueError(f"judgement allotment_bytes={got[0]}, limits_basis_bytes={got[1]}: S\'s 1 GiB, or "\n                         f"8 GiB at S\'s limits (L-T13)")\n    return v["allotment_bytes"]', 'test_l'),
 ("L-T13: any combination taken", 'r110/judge.py', '    if got not in ((LIMITS_BASIS, None), tuple(L_JUDGEMENT.values())):', '    if False:', 'test_l'),
 ("L-T13: 8 GiB without a basis taken", 'r110/judge.py', '    if got not in ((LIMITS_BASIS, None), tuple(L_JUDGEMENT.values())):', '    if got not in ((LIMITS_BASIS, None), tuple(L_JUDGEMENT.values()), (8 << 30, None)):', 'test_l'),
 ("L-T13: L's basis 8 GiB", 'r110/judge.py', 'L_JUDGEMENT = {"allotment_bytes": 8 << 30, "limits_basis_bytes": LIMITS_BASIS}', 'L_JUDGEMENT = {"allotment_bytes": 8 << 30, "limits_basis_bytes": 8 << 30}', 'test_l'),
 ("L-T13: the judge not refusing up front", 'r110/judge.py', '    limits_basis(v)\n    if refusal_first(tl):', '    if refusal_first(tl):', 'test_l'),
 ("L-T13: r110-l's judgement values not stated", 'r110/campaign.py', '        for name, v in judge.L_JUDGEMENT.items():\n            if j.get(name) != v:', '        for name, v in ():\n            if j.get(name) != v:', 'test_l'),
 ("L-T13: r110-l's judgement values not the plan's", 'r110/campaign.py', '        want_j.update(judge.L_JUDGEMENT)\n', '', 'test_l'),
 ("L-T13: every campaign's judgement at L's", 'r110/campaign.py', '    if campaign_of(rid) == CAMPAIGN_L:\n        # D11', '    if True:\n        # D11', 'test_l'),
 ("L-T13: D20's binary not pinned", 'r110/campaign.py', '    for name, v in L_BINARY.items():\n        if cfg["binary"].get(name) != v:', '    for name, v in ():\n        if cfg["binary"].get(name) != v:', 'test_l'),
 ("L-T13: D20's archive not pinned", 'r110/campaign.py', '            "archive_sha256": "8677a633102f3b453baf6c781217460626df2740fb10001adf0268ad1bdbd312"}', '}', 'test_l'),
 ("L-T13: an unpublished candidate for L", 'r110/campaign.py', 'L_BINARY = {"kind": "published-archive", "commit"', 'L_BINARY = {"commit"', 'test_l'),
 # L-T14: the ledger's group commit (LM1's fills at about 53/s).
 ("L-T14: a write returning before its sync", 'r110/ledger.py', '            while self._synced < mine:', '            while False:', 'test_load'),
 ("L-T14: a line not flushed before the sync", 'r110/ledger.py', '                self._f.write(line)\n                self._f.flush()\n            except', '                self._f.write(line)\n            except', 'test_load'),
 ("L-T14: a failed sync not failing the writer", 'r110/ledger.py', '                if err is not None:\n                    self._failed', '                if False:\n                    self._failed', 'test_load'),
 ("L-T14: a waiter going on after a failed sync", 'r110/ledger.py', '                if self._failed:\n                    raise LedgerFailure(self._failed)\n                if self._syncing:', '                if self._syncing:', 'test_load'),
 ("L-T14: the syncs not shared", 'r110/ledger.py', '                self._syncing, upto = True, self._written', '                self._syncing, upto = True, mine', 'test_load'),
 ("L-T14: two syncs at once", 'r110/ledger.py', '                if self._syncing:\n                    self._synced_cv.wait()\n                    continue', '                if False:\n                    self._synced_cv.wait()\n                    continue', 'test_load'),
 ("L-T14: a success after a failure during the sync", 'r110/ledger.py', '            # a failure.\n            if self._failed:\n                raise LedgerFailure(self._failed)\n', '            # a failure.\n', 'test_load'),
 ("L-T14: close not waiting for the sync", 'r110/ledger.py', '            while self._syncing:\n                self._synced_cv.wait()\n            try:\n                self._f.close()', '            try:\n                self._f.close()', 'test_load'),
]

# Entries whose removal makes the code under test wait for ever: their
# timeout is the detection (name -> why).
TIMEOUT_DETECTS = {
    "L-T4: a PUT step's keys scanned per key": "LScale counts the scan at once, but test_load's 10^5-key "
                                                "heartbeat step then takes minutes",
    "load group not stopped": "the group's stop faked as confirmed: the guard then reaps the load with no timeout, "
                              "and the load, never stopped, never ends",
    "F3: the load reaped before its group is stopped": "the guard waits for the load before stopping it: the load "
                                                       "only ends when stopped",
}
# Entries whose removal makes the code under test kill the test process
# itself: its death by a signal is the detection (name -> why).
DIED_DETECTS = {
    "guard: signals itself (pid)": "the guard's own pid no longer skipped: the guard, run in the test process, "
                                   "signals that process (test_guard's test_the_guard_never_signals_itself)",
}
# Entries whose killing tests run only on Linux (name -> why): elsewhere
# they are "not run here", never killed or survived.
LINUX_ONLY = {
    "binary: the exe read without the start time (Linux only)": "test_c3_binary's /proc tests (skipped elsewhere)",
    "H: the precheck takes itself for the campaign": "test_c3_binary's /proc tests (skipped elsewhere)",
    "H: another CARGO_HOME accepted": "test_c3_binary's /proc tests (skipped elsewhere)",
    "H: another campaign's directories taken for this one's": "test_c3_binary's /proc tests (skipped elsewhere)",
    "H: this campaign's run directories not seen": "test_c3_binary's /proc tests (skipped elsewhere)",
    "H: another campaign's live process not seen": "test_c3_binary's /proc tests (skipped elsewhere)",
    "l: an r110-l live process not seen": "test_c3_binary's /proc tests (skipped elsewhere)",
    "finish: watching ended with stops unconfirmed": "test_integration.FinalStops, whose real sentinel does not "
                                                     "start on macOS (both its tests fail there without a mutant)",
}

ON_LINUX = sys.platform.startswith("linux")
BENCH = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# What a mutant's tree holds: ``fresh`` copied for each mutant, ``shared``
# (read by the tests only) copied once per run and linked into each tree.
TREE = {"root": os.path.dirname(os.path.dirname(BENCH)), "fresh": ["benchmarks/linux/r110"],
        "shared": ["crates"], "workdir": "benchmarks/linux", "package": "r110.tests"}
# Errors that say the mutant is broken, not that a test saw the change.
BROKEN = ("SyntaxError", "IndentationError", "TabError", "NameError", "UnboundLocalError", "ImportError",
          "ModuleNotFoundError")
IGNORE = shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo")

# Runs one test module and writes what it saw, with the sha256 of every
# source the import system compiled (argv: module, report, target, tree).
BOOT = r'''
import errno, hashlib, importlib.machinery, json, os, sys, traceback, unittest
names, report, target, tree = sys.argv[1:5]
target, tree = os.path.realpath(target), os.path.realpath(tree)
compiled = {}
to_code = importlib.machinery.SourceFileLoader.source_to_code


def source_to_code(self, data, path, *a, **k):
    raw = data if isinstance(data, bytes) else bytes(data) if not isinstance(data, str) else data.encode()
    compiled[os.path.realpath(path)] = hashlib.sha256(raw).hexdigest()
    return to_code(self, data, path, *a, **k)


importlib.machinery.SourceFileLoader.source_to_code = source_to_code
sys.path.insert(0, ".")
# The environment's errors: never a test seeing a change. "resource": a
# limit of the machine (also when raised through the mutated code); "os":
# any other OSError (a kill only through the mutated code).
RESOURCE_ERRNOS = {errno.EMFILE, errno.ENFILE, errno.ENOSPC, errno.ENOMEM, errno.EDQUOT, errno.EAGAIN, errno.EIO,
                   errno.EROFS, errno.EBUSY, errno.ETXTBSY, errno.ENOBUFS}


def env_kind(e):
    if isinstance(e, (MemoryError, SystemExit)) or isinstance(e, OSError) and e.errno in RESOURCE_ERRNOS:
        return "resource"
    return "os" if isinstance(e, OSError) else None


class Result(unittest.TestResult):
    def note(self, kind, test, err, case=None):
        frames = [os.path.realpath(f.filename) for f in traceback.extract_tb(err[2])]
        self.notes.append({"kind": kind, "test": test.id(), "case": case or test.id(), "type": err[0].__name__,
                           "in_target": target in frames, "env": env_kind(err[1]),
                           "text": "".join(traceback.format_exception(*err))[-3000:]})

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.note("failure", test, err)

    def addError(self, test, err):
        super().addError(test, err)
        self.note("error", test, err)

    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is not None:
            self.note("failure" if issubclass(err[0], test.failureException) else "error", subtest, err, test.id())


out = {"run": 0, "skipped": 0, "notes": [], "load_error": None}
try:
    result = Result()
    result.notes = []
    loader = unittest.defaultTestLoader
    (loader.loadTestsFromNames(json.loads(names)) if names.startswith("[") else loader.loadTestsFromName(names)) \
        .run(result)
    out.update(run=result.testsRun, skipped=len(result.skipped), notes=result.notes)
except BaseException as e:  # noqa: BLE001 - recorded, never taken as a test failure
    out["load_error"] = traceback.format_exc()[-3000:]
    out["load_error_type"] = type(e).__name__
    out["load_error_env"] = env_kind(e)
    out["load_error_in_target"] = target in [os.path.realpath(f.filename) for f in traceback.extract_tb(e.__traceback__)]
loaded = {}
for m in list(sys.modules.values()):
    f = getattr(m, "__file__", None)
    if isinstance(f, str) and f.endswith(".py") and os.path.realpath(f).startswith(tree + os.sep):
        loaded[os.path.realpath(f)] = compiled.get(os.path.realpath(f))
out.update(loaded=loaded, target_sha256=compiled.get(target))
with open(report, "w") as f:
    json.dump(out, f)
'''


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def tree_digest(tree):
    """sha256 over every file of the tree's mutated part (path and bytes;
    bytecode caches left out: tests run from the tree may write them)."""
    h = hashlib.sha256()
    for part in tree["fresh"]:
        top = os.path.join(tree["root"], part)
        for d, dirs, files in os.walk(top):
            dirs[:] = sorted(x for x in dirs if x != "__pycache__")
            for n in sorted(x for x in files if not x.endswith((".pyc", ".pyo"))):
                p = os.path.join(d, n)
                h.update(os.path.relpath(p, tree["root"]).encode() + b"\0")
                with open(p, "rb") as f:
                    h.update(sha256(f.read()).encode())
    return h.hexdigest()


def make_tree(tree, dest, shared_dir):
    """A fresh copy of the tree under ``dest``; returns its root."""
    root = os.path.join(dest, "tree")
    for part in tree["fresh"]:
        shutil.copytree(os.path.join(tree["root"], part), os.path.join(root, part), ignore=IGNORE, symlinks=True)
    for part in tree.get("shared", []):
        if os.path.exists(os.path.join(shared_dir, part)):
            os.makedirs(os.path.dirname(os.path.join(root, part)), exist_ok=True)
            os.symlink(os.path.join(shared_dir, part), os.path.join(root, part))
    return root


def module_of(entry):
    return entry[4] if len(entry) > 4 else "test_load"


# The test processes running (killed when the run is interrupted), and
# set once the run stops: no test process starts after it.
LIVE, LIVE_LOCK, STOPPING = set(), threading.Lock(), threading.Event()
# Every test process gets ``MARK=<run>:<n>`` in its environment, which the
# processes it starts inherit (also in a session of their own): what is
# left of them is found by it and killed.
MARK = "R110_MUTATE_MARK"
COUNTER = iter(range(1 << 62))


class Stopped(Exception):
    pass


def marked(pred):
    """The pids of this user's processes whose environment holds MARK with
    a value ``pred`` accepts (never this process)."""
    pids = set()
    if os.path.isdir("/proc/self"):
        key = MARK.encode() + b"="
        for n in os.listdir("/proc"):
            try:
                with open(f"/proc/{n}/environ", "rb") as f:
                    env = f.read().split(b"\0")
            except (OSError, ValueError):
                continue
            if any(kv.startswith(key) and pred(kv[len(key):].decode(errors="replace")) for kv in env):
                pids.add(int(n))
    else:
        r = subprocess.run(["ps", "-AEww", "-o", "pid=,command="], capture_output=True, text=True, timeout=60)
        for line in r.stdout.splitlines():
            pid, _, rest = line.strip().partition(" ")
            if pid.isdigit() and any(w.startswith(MARK + "=") and pred(w[len(MARK) + 1:]) for w in rest.split(" ")):
                pids.add(int(pid))
    pids.discard(os.getpid())
    return pids


def sweep(pred):
    """Kill every process ``marked(pred)`` names (a few rounds: one being
    killed may have started another); returns how many were found."""
    found = set()
    for _ in range(5):
        pids = marked(pred)
        if not pids:
            break
        found |= pids
        for pid in pids:
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
    return len(found)


def kill_group(p):
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    p.wait()


def execute(tree, root, d, module, target, timeout, run_mark=""):
    """Runs one test module (or a list of test IDs) in the tree at
    ``root``: (report or None, log tail, exit status), or ("timeout", log
    tail, None). Raises ``Stopped`` once the run stops."""
    work = os.path.join(root, tree["workdir"])
    report = os.path.join(d, "report.json")
    log_path = os.path.join(d, "log")
    argv = [sys.executable, "-I", "-B", "--check-hash-based-pycs", "always", "-X",
            f"pycache_prefix={os.path.join(d, 'pyc')}", "-W", "ignore", "-c", BOOT,
            json.dumps(module) if isinstance(module, list) else f"{tree['package']}.{module}", report, target, root]
    mark = f"{run_mark}:{next(COUNTER)}"
    with open(log_path, "wb") as log:
        with LIVE_LOCK:
            if STOPPING.is_set():
                raise Stopped()
            p = subprocess.Popen(argv, cwd=work, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                 start_new_session=True,
                                 env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1", **{MARK: mark}))
            LIVE.add(p)
        try:
            rc = p.wait(timeout=timeout)
            timed_out = False
        except subprocess.TimeoutExpired:
            rc, timed_out = None, True
        finally:
            kill_group(p)
            sweep(lambda v: v == mark)
            with LIVE_LOCK:
                LIVE.discard(p)
    with open(log_path, "rb") as f:
        tail = f.read()[-2000:].decode(errors="replace")
    if timed_out:
        return "timeout", tail, None
    try:
        with open(report) as f:
            return json.load(f), tail, rc
    except (OSError, ValueError):
        return None, tail, rc


def child_proof(target, mutated):
    """Why the tests' own processes ran the mutant of ``target`` when the
    test process did not import it, or None: the file still holds the
    mutant, and the bytecode a process of this run wrote for it (the tree
    had none before) is the mutant's code."""
    raw = mutated.encode()
    with open(target, "rb") as f:
        if f.read() != raw:
            return None
    base = os.path.splitext(os.path.basename(target))[0]
    pyc = os.path.join(os.path.dirname(target), "__pycache__", f"{base}.{sys.implementation.cache_tag}.pyc")
    try:
        with open(pyc, "rb") as f:
            data = f.read()
        code = marshal.loads(data[16:])
    except (OSError, ValueError, EOFError, TypeError):
        return None
    if int.from_bytes(data[4:8], "little") != 0 or int.from_bytes(data[12:16], "little") != len(raw) \
            or code != compile(mutated, target, "exec", dont_inherit=True):
        return None
    return "imported by the tests' own processes only: their bytecode of it is the mutant's"


def in_file(text, target):
    """Whether a traceback's text names ``target`` itself (not a file whose
    name ends the same, as test_x.py for x.py)."""
    return any(f'File "{p}"' in text for p in {target, os.path.realpath(target)})


def classify(rep, target, want, tail="", baseline=(), elsewhere=None):
    """(outcome, detail, the IDs of the tests that killed it) of one run; ``want`` is the sha256 the mutated
    file must have been compiled from (None: a control, no target).
    Failures and errors of the tests in ``baseline`` (those that fail in
    the control too) are not counted. ``elsewhere``: the proof that the
    tests' own processes ran the mutant when the test process did not
    import it (None: none)."""
    if rep is None:
        return "error", f"no report: the test process crashed ({tail[-300:]!r})", []
    if rep.get("load_error"):
        last = rep["load_error"].strip().splitlines()[-1]
        if want is not None and rep.get("load_error_in_target") and rep.get("load_error_type") in BROKEN:
            return "broken mutant", f"the test run ended: {last}", []
        if want is not None and rep.get("load_error_in_target") and rep.get("load_error_env") != "resource":
            return "killed", f"the test run ended: {rep['load_error_type']} raised through the mutated code", []
        return "error", "the tests did not load: " + last, []
    cached = sorted(p for p, h in rep["loaded"].items() if h is None)
    if cached:
        return "error", f"loaded without compiling their source (a cache?): {cached}", []
    if want is not None:
        real = os.path.realpath(target)
        if rep["target_sha256"] is None and elsewhere is None:
            return "error", "the mutated file was not imported by the test process (nor proven in its children)", []
        if rep["target_sha256"] is not None and rep["target_sha256"] != want:
            return "error", f"compiled {rep['target_sha256'][:12]}, not the mutant {want[:12]}", []
    notes = [n for n in rep["notes"] if n["test"] not in baseline]
    broken = [n for n in notes if n["type"] in BROKEN and want and (n["in_target"] or in_file(n["text"], target))]
    if broken:
        return "broken mutant", f"{broken[0]['type']} in {broken[0]['test']}", []
    if want is not None and rep["target_sha256"] is not None and rep["loaded"].get(real) != want:
        return "error", "the imported module is not the mutant's source", []
    imports = [n for n in notes if n["type"] in BROKEN]
    if imports:
        return "error", f"{imports[0]['type']} outside the mutated file in {imports[0]['test']}", []
    if rep["run"] == 0:
        return "error", "no test ran", []
    cases = lambda ns: sorted({n.get("case", n["test"]) for n in ns})  # noqa: E731
    failures = [n for n in notes if n["kind"] == "failure"]
    if failures:
        return "killed", f"{len(failures)} failed, e.g. {failures[0]['test']}", cases(failures)
    # Raised through the mutated code, unless a limit of the machine.
    through = [n for n in notes if n["kind"] == "error" and n["in_target"] and n.get("env") != "resource"]
    if through:
        return "killed", f"{len(through)} raised through the mutated code, e.g. {through[0]['test']} " \
                         f"({through[0]['type']})", cases(through)
    # A test's own code erring on what the mutant returned or left out (a
    # missing key, None where a record was): seen, as the control passes.
    seen = [n for n in notes if n["kind"] == "error" and not n["in_target"] and not n.get("env")]
    if seen:
        return "killed", f"{len(seen)} errored in the test, e.g. {seen[0]['test']} ({seen[0]['type']})", cases(seen)
    if notes:
        return "error", f"environment errors only, e.g. {notes[0]['test']} ({notes[0]['type']})", []
    return "survived", f"{rep['run']} ran, {rep['skipped']} skipped", []


def confirm(tree, session, shared_dir, timeout, path, cases, run_mark):
    """The killing tests ``cases`` run again on a fresh unmutated tree:
    (those that fail there too, or None when the run gave no report)."""
    d = tempfile.mkdtemp(prefix="confirm-", dir=session)
    try:
        root = make_tree(tree, d, shared_dir)
        target = os.path.join(root, tree["workdir"], path)
        rep, _tail, _rc = execute(tree, root, d, list(cases), target, timeout, run_mark)
        if not isinstance(rep, dict) or rep.get("load_error") or rep["run"] == 0:
            return None
        return sorted({n.get("case", n["test"]) for n in rep["notes"]})
    finally:
        shutil.rmtree(d, ignore_errors=True)


def run_one(tree, entry, session, shared_dir, timeout, prepare=None, baseline=(), run_mark=""):
    """One mutant (``entry`` None: the control of ``module``) in its own
    fresh tree: a dict with outcome, detail and the mutant's sha256. A
    kill by tests is confirmed: the killing tests must pass on an
    unmutated tree (those that fail there are flaky, never a kill)."""
    name, path, old, new = entry[:4]
    module = module_of(entry)
    res = {"name": name, "module": module, "file": path, "sha256": None}
    d = tempfile.mkdtemp(prefix="mutant-", dir=session)
    try:
        root = make_tree(tree, d, shared_dir)
        target = os.path.join(root, tree["workdir"], path) if path else None
        want = None
        if old is not None:
            with open(target, encoding="utf-8") as f:
                src = f.read()
            if src.count(old) != 1:
                return dict(res, outcome="error", detail=f"the original text found {src.count(old)} times")
            mutated = src.replace(old, new)
            want = res["sha256"] = sha256(mutated.encode())
            try:
                compile(mutated, target, "exec")
            except SyntaxError as e:
                return dict(res, outcome="broken mutant", detail=f"does not compile: {e}")
            with open(target, "w", encoding="utf-8") as f:
                f.write(mutated)
        if prepare:
            prepare(d, root, target)
        rep, tail, rc = execute(tree, root, d, module, target or root, timeout, run_mark)
        if rep is None and want is not None and name in DIED_DETECTS and rc is not None and rc < 0:
            return dict(res, outcome="killed", detail=f"the test process died by signal {-rc}, declared: "
                                                      f"{DIED_DETECTS[name]}")
        if rep == "timeout":
            if name in TIMEOUT_DETECTS:
                return dict(res, outcome="killed", detail=f"timeout after {timeout} s, declared: "
                                                          f"{TIMEOUT_DETECTS[name]}")
            return dict(res, outcome="timeout", detail=f"after {timeout} s")
        elsewhere = None
        if isinstance(rep, dict) and want is not None and rep.get("target_sha256") is None:
            elsewhere = child_proof(target, mutated)
        outcome, detail, cases = classify(rep, target, want, tail, baseline, elsewhere)
        if outcome == "killed" and cases and want is not None:
            again = confirm(tree, session, shared_dir, timeout, path, cases, run_mark)
            if again is None:
                outcome, detail = "error", f"{detail}; the killing tests did not run again unmutated"
            else:
                flaky = sorted(set(cases) & set(again))
                if flaky:
                    res["flaky_tests"] = flaky
                if len(flaky) == len(cases):
                    outcome, detail = "flaky", f"{detail}; every killing test also fails unmutated: {flaky}"
                else:
                    detail += f"; {len(cases) - len(flaky)} of {len(cases)} killing tests pass unmutated" + \
                        (f" (flaky: {flaky})" if flaky else "")
        if outcome in ("killed", "survived") and elsewhere:
            detail += f"; {elsewhere}"
        failing = sorted({n["test"] for n in rep["notes"]}) if isinstance(rep, dict) else []
        if want is None and outcome != "survived" and failing \
                and not any(t.startswith("unittest.loader.") for t in failing) and rep["run"] > len(failing) \
                and classify(rep, target, want, tail, set(failing))[0] == "survived":
            # A control whose only problem is some tests failing without a
            # mutant: those tests are left out of the mutants' verdicts.
            return dict(res, outcome="baseline", detail=f"{len(failing)} test(s) fail without a mutant, "
                                                        f"not counted: {failing}", baseline=failing)
        return dict(res, outcome=outcome, detail=detail)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def run(entries, tree=TREE, timeout=600, out=print, tmp=None, prepare=None, jobs=1):
    """Every entry (``jobs`` at a time), after a run of each test module it
    uses without a mutant (its control); returns the results in the
    entries' order. The tree at ``tree["root"]`` is only read."""
    before = tree_digest(tree)
    STOPPING.clear()
    session = tempfile.mkdtemp(prefix="r110-mutate-", dir=tmp)
    run_mark = os.path.basename(session)
    results = [None] * len(entries)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=max(1, jobs))
    try:
        shared_dir = os.path.join(session, "shared")
        for part in tree.get("shared", []):
            if os.path.isdir(os.path.join(tree["root"], part)):
                shutil.copytree(os.path.join(tree["root"], part), os.path.join(shared_dir, part), ignore=IGNORE,
                                symlinks=True)
        here = ON_LINUX
        modules = sorted({module_of(e) for e in entries if here or e[0] not in LINUX_ONLY})
        futures = {m: pool.submit(run_one, tree, (f"control {m}", None, None, None, m), session, shared_dir, timeout,
                                  None, (), run_mark) for m in modules}
        controls = {}
        for m in modules:
            controls[m] = c = futures[m].result()
            out(f"control {m}: {c['outcome']} ({c['detail']})")

        def one(entry):
            name, module = entry[0], module_of(entry)
            base = {"name": name, "module": module, "file": entry[1], "sha256": None}
            if name in LINUX_ONLY and not here:
                return dict(base, outcome="not run here", detail=LINUX_ONLY[name])
            c = controls[module]
            if c["outcome"] not in ("survived", "baseline"):
                return dict(base, outcome="error", detail=f"the control of {module} is not clean: {c['outcome']}")
            r = run_one(tree, entry, session, shared_dir, timeout, prepare, c.get("baseline", ()), run_mark)
            return dict(r, excluded=list(c.get("baseline", ())))

        pending = {pool.submit(one, e): i for i, e in enumerate(entries)}
        for f in concurrent.futures.as_completed(pending):
            r = results[pending[f]] = f.result()
            proof = f"; compiled {r['sha256'][:12]}" if r["sha256"] and r["outcome"] in ("killed", "survived") else ""
            out(f"{r['name']}: {r['outcome']} ({r['detail']}) [{r['module']}{proof}]")
    finally:
        # The cleanup is not interrupted again (a second Ctrl-C).
        main_thread = threading.current_thread() is threading.main_thread()
        old = [(sig, signal.signal(sig, signal.SIG_IGN)) for sig in (signal.SIGINT, signal.SIGTERM)] \
            if main_thread else []
        try:
            with LIVE_LOCK:
                STOPPING.set()
                for p in list(LIVE):
                    try:
                        os.killpg(p.pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass
            pool.shutdown(wait=True, cancel_futures=True)
            sweep(lambda v: v.startswith(run_mark + ":"))
            shutil.rmtree(session, ignore_errors=True)
        finally:
            for sig, h in old:
                signal.signal(sig, h)
    if tree_digest(tree) != before:
        out("ERROR: the tree changed during the run (edited by something else?): the results are void")
        for r in results:
            r.update(outcome="error", detail="the tree changed during the run")
    return results


def main(argv=None, entries=None, tree=TREE):
    import argparse
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("modules", nargs="*", help="only the entries of these test modules")
    ap.add_argument("--name", action="append", default=[], help="only this entry (repeatable)")
    ap.add_argument("--json", help="write one JSON line per entry here")
    ap.add_argument("--timeout", type=float, default=600)
    ap.add_argument("--jobs", type=int, default=1, help="mutants run at a time (each in its own tree)")
    ap.add_argument("--tmp", help="where the temporary trees go (default: the system's)")
    ap.add_argument("--linux-only", action="store_true", help="only the entries in LINUX_ONLY")
    # Anything but killed fails the run unless accepted here.
    for flag in ("not-run-here", "excluded-tests", "flaky", "errors", "broken"):
        ap.add_argument(f"--accept-{flag}", action="store_true")
    a = ap.parse_args(argv)
    every = muts if entries is None else entries
    entries = [e for e in every if (not a.modules or module_of(e) in a.modules)
               and (not a.name or e[0] in a.name) and (not a.linux_only or e[0] in LINUX_ONLY)]
    unknown = set(a.name) - {e[0] for e in every}
    if unknown:
        ap.error(f"no such entries: {sorted(unknown)}")

    def term(*_):
        raise KeyboardInterrupt
    old = signal.signal(signal.SIGTERM, term)
    try:
        results = run(entries, tree=tree, timeout=a.timeout, out=lambda s: print(s, flush=True), tmp=a.tmp, jobs=a.jobs)
    except (KeyboardInterrupt, Stopped):
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        print("interrupted: the working tree was never written", file=sys.stderr)
        return 130
    finally:
        signal.signal(signal.SIGTERM, old)
    if a.json:
        with open(a.json, "w") as f:
            for r in results:
                f.write(json.dumps(r) + "\n")
    counts = {}
    for r in results:
        counts[r["outcome"]] = counts.get(r["outcome"], 0) + 1
    print("summary: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())))
    excluded = sorted({t for r in results for t in r.get("excluded", [])})
    flaky = sorted({t for r in results for t in r.get("flaky_tests", [])})
    if excluded:
        print(f"excluded (failing without a mutant): {len(excluded)} test(s): {excluded}")
    if flaky:
        print(f"flaky (a killing test failing unmutated too): {len(flaky)} test(s): {flaky}")
    accepted = {"killed"} | {o for o, f in (("not run here", a.accept_not_run_here), ("flaky", a.accept_flaky),
                                            ("error", a.accept_errors), ("broken mutant", a.accept_broken)) if f}
    bad = sorted(set(counts) - accepted)
    if excluded and not a.accept_excluded_tests:
        bad.append("excluded tests")
    if flaky and not a.accept_flaky:
        bad.append("flaky tests")
    if bad:
        print(f"not accepted: {sorted(set(bad))}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
