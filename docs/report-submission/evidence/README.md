# Supporting data

See Appendix E. Run `python evidence/check_results.py` from the package root with Python 3.11. The checks use the standard library and require assertions to be enabled. All times are UTC.

* gvt-2020-09-17.csv contains minute aggregates from the [daily GVTBTC archive](https://data.binance.vision/data/spot/daily/trades/GVTBTC/GVTBTC-trades-2020-09-17.zip) for 17:50 through 18:14. Use timestamp and trade ID order. Prices are in satoshis, traded value in BTC. Empty minutes have no prices. This is a calibration case.
* simulated-latency.csv contains the individual delays in the four recorded simulation groups. It excludes the separate local burst.
* okx.csv retains line number, message type, instrument, final trade ID and fill count in arrival order. The two acknowledgements and the pong stay in the extract so readers can check the denominator. Identifiers for network connections and unrelated fields are excluded.
* Run python evidence/recount_okx.py from the package root. Its standard output should match okx-check.json. Python 3.11 needs no extra packages for this check.

* announcements.csv records the Binance UTC label times and the number of source entries per consolidated event. The GVT calibration case is kept separate from the ten held-out events. The checker joins the event extract by instrument and UTC day. The accompanying boundary cases illustrate the matching rule and zero floor with constructed times. They cannot reproduce the original eight alert timestamps.
* partition-replay.csv contains three archived runs of the same 13,120 SNM and SNGLS trades. The three-partition input split was 7,157 / 5,963 / 0. The table counts all alert types and venue views. Do not combine these counts with the Weighted evaluation.
* weighted-events.csv records ten event-level outcomes from the independent Weighted replay. The date labels the event, while the totals include the control day. A blank first delay means that no eligible alert reached the event. A zero means that the earliest matched window ended at or before the announcement.
* history.json records the paired GVT and GTO calibration experiment with three baseline policies. Candidate counts are per instrument. These trials are separate from the ten independent events.
* feature-parity.json contains the local Spark and Flink comparisons, GVT first and GTO second. The two error fields describe discrepancies on the same 68 rows. This overlap is taken from the experiment account. Counts alone cannot prove it.
* retry.json compares a file-output recovery simulation with and without retaining the first alert. deposit.json contains the simulated accumulator history and two decision summaries. Neither extract represents a new production run.
* offline.json lists the collected outcomes in the nine selected test groups. Seven deselected integration tests have no outcome records. The checker counts the results already recorded and does not invoke the test runner.

The interface captures show the archived local feed and replay sessions. They do not represent a new deployment. The complete cluster logs, training data and historical replay files are outside this package.
