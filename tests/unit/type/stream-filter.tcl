# Tests for the FILTER / MAXSCAN options of XRANGE, XREVRANGE and XREAD.

# Convert a flat RESP2 reply (or a RESP3 map, which the Tcl client already
# returns as a dict) into a dict. Both are valid Tcl dicts, but this keeps the
# intent explicit and normalizes the representation.
proc fdict {reply} {
    return [dict create {*}$reply]
}

# For an XREAD filtered reply: return a list of dicts, one per stream.
proc xread_streams {reply} {
    set res {}
    foreach s [dict get [fdict $reply] streams] {
        lappend res [fdict $s]
    }
    return $res
}

# Return the list of entry IDs from an 'entries' array.
proc entry_ids {entries} {
    set ids {}
    foreach e $entries {lappend ids [lindex $e 0]}
    return $ids
}

# Add N entries i-0 (i=1..N). Entries whose index is a multiple of 5 have a
# different field layout (an additional "tag" field); every third entry
# has region eu, the others us. Field "n" is the (integer-encodable) index.
proc fill_mixed {key n} {
    for {set i 1} {$i <= $n} {incr i} {
        set region [expr {$i % 3 == 0 ? "eu" : "us"}]
        if {$i % 5 == 0} {
            r xadd $key $i-0 region $region n $i tag t$i
        } else {
            r xadd $key $i-0 region $region n $i
        }
    }
}

# Page through the whole stream with XRANGE (forward) or XREVRANGE (reverse)
# using last_scanned for continuation. Returns {ids pages}.
proc page_all {dir key maxscan filter} {
    set ids {}
    set pages 0
    set cur [expr {$dir eq "fwd" ? "-" : "+"}]
    while {1} {
        if {$dir eq "fwd"} {
            set res [fdict [r xrange $key $cur + FILTER $filter MAXSCAN $maxscan]]
        } else {
            set res [fdict [r xrevrange $key $cur - FILTER $filter MAXSCAN $maxscan]]
        }
        incr pages
        lappend ids {*}[entry_ids [dict get $res entries]]
        set st [dict get $res status]
        if {$st eq "exhausted"} break
        assert_equal budget_exhausted $st
        set cur "([dict get $res last_scanned]"
        if {$pages > 100000} {fail "paging does not terminate"}
    }
    return [list $ids $pages]
}

start_server {tags {"stream"}} {

    ########################################################################
    # Basic shapes
    ########################################################################

    test {XRANGE FILTER basic reply shape in RESP2 and key order} {
        r flushall
        r xadd s 1-0 region eu amount 5
        r xadd s 2-0 region us amount 7
        r xadd s 3-0 region eu amount 9
        set raw [r xrange s - + FILTER {.region == "eu"}]
        # Flat alternating array, keys in the documented order.
        assert_equal {entries last_scanned status} [dict keys [fdict $raw]]
        assert_equal entries [lindex $raw 0]
        assert_equal last_scanned [lindex $raw 2]
        assert_equal status [lindex $raw 4]
        set d [fdict $raw]
        assert_equal {{1-0 {region eu amount 5}} {3-0 {region eu amount 9}}} [dict get $d entries]
        assert_equal 3-0 [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
    }

    test {XRANGE FILTER is a map in RESP3, an alternating array in RESP2 (raw protocol)} {
        r flushall
        r xadd s 1-0 a 1
        foreach {proto header} {2 {*6} 3 {%3}} {
            # With --force-resp3 the test client turns HELLO 2 into HELLO 3.
            if {$::force_resp3 && $proto == 2} continue
            set rd [redis_deferring_client]
            $rd hello $proto
            $rd read
            $rd readraw 1
            $rd xrange s - + FILTER {.a == 1}
            assert_equal $header [$rd read]
            $rd close
        }
    }

    test {XRANGE FILTER null last_scanned for absent key, RESP2 and RESP3} {
        r flushall
        foreach proto {2 3} {
            r hello $proto
            set d [fdict [r xrange nokey - + FILTER {.a == 1}]]
            assert_equal {entries last_scanned status} [dict keys $d]
            assert_equal {} [dict get $d entries]
            assert_equal {} [dict get $d last_scanned]
            assert_equal exhausted [dict get $d status]
        }
        r hello 2
    }

    test {XRANGE FILTER null is a real protocol null (raw)} {
        foreach {proto nullline} {2 {$-1} 3 {_}} {
            # With --force-resp3 the test client turns HELLO 2 into HELLO 3.
            if {$::force_resp3 && $proto == 2} continue
            set rd [redis_deferring_client]
            $rd hello $proto
            $rd read
            $rd readraw 1
            $rd xrange nokey - + FILTER {.a == 1}
            set lines {}
            for {set i 0} {$i < 11} {incr i} {lappend lines [$rd read]}
            assert_equal $nullline [lindex $lines 6]
            $rd close
        }
    }

    test {XRANGE/XREVRANGE FILTER in RESP3 returns dicts with the same content} {
        r flushall
        fill_mixed s 12
        set r2 [fdict [r xrange s - + FILTER {.region == "eu"}]]
        r hello 3
        set r3 [r xrange s - + FILTER {.region == "eu"}]
        set r3rev [r xrevrange s + - FILTER {.region == "eu"}]
        r hello 2
        assert_equal $r2 $r3
        assert_equal [lreverse [dict get $r2 entries]] [dict get $r3rev entries]
        assert_equal 1-0 [dict get $r3rev last_scanned]
    }

    test {XRANGE FILTER with no match returns empty entries but last_scanned and exhausted} {
        r flushall
        r xadd s 1-0 a 1
        r xadd s 2-0 a 2
        set d [fdict [r xrange s - + FILTER {.a == 3}]]
        assert_equal {} [dict get $d entries]
        assert_equal 2-0 [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
    }

    test {XRANGE FILTER empty range yields null last_scanned} {
        r flushall
        r xadd s 5-0 a 1
        set d [fdict [r xrange s 1 2 FILTER {.a == 1}]]
        assert_equal {} [dict get $d entries]
        assert_equal {} [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
    }

    test {XRANGE FILTER COUNT 0 returns count_reached with null last_scanned} {
        r flushall
        r xadd s 1-0 a 1
        set d [fdict [r xrange s - + COUNT 0 FILTER {.a == 1}]]
        assert_equal {} [dict get $d entries]
        assert_equal {} [dict get $d last_scanned]
        assert_equal count_reached [dict get $d status]
        # Also on an absent key the COUNT 0 shortcut must not break the shape.
        set d [fdict [r xrange nokey - + COUNT 0 FILTER {.a == 1}]]
        assert_equal {} [dict get $d entries]
        assert_equal {} [dict get $d last_scanned]
    }

    test {XRANGE FILTER COUNT stops at COUNT matches with count_reached} {
        r flushall
        for {set i 1} {$i <= 10} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s - + COUNT 2 FILTER {.n > 3}]]
        assert_equal {4-0 5-0} [entry_ids [dict get $d entries]]
        assert_equal 5-0 [dict get $d last_scanned]
        assert_equal count_reached [dict get $d status]
        # COUNT larger than matches -> exhausted.
        set d [fdict [r xrange s - + COUNT 100 FILTER {.n > 3}]]
        assert_equal 7 [llength [dict get $d entries]]
        assert_equal exhausted [dict get $d status]
    }

    test {XRANGE FILTER exclusive ranges and bounded ranges} {
        r flushall
        for {set i 1} {$i <= 10} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s (3-0 (8-0 FILTER {.n >= 0}]]
        assert_equal {4-0 5-0 6-0 7-0} [entry_ids [dict get $d entries]]
        assert_equal 7-0 [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
        set d [fdict [r xrevrange s (8-0 (3-0 FILTER {.n >= 0}]]
        assert_equal {7-0 6-0 5-0 4-0} [entry_ids [dict get $d entries]]
        assert_equal 4-0 [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
    }

    test {XREVRANGE FILTER order and COUNT} {
        r flushall
        for {set i 1} {$i <= 10} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrevrange s + - FILTER {.n % 2 == 0}]]
        assert_equal {10-0 8-0 6-0 4-0 2-0} [entry_ids [dict get $d entries]]
        assert_equal 1-0 [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
        set d [fdict [r xrevrange s + - COUNT 2 FILTER {.n % 2 == 0}]]
        assert_equal {10-0 8-0} [entry_ids [dict get $d entries]]
        assert_equal 8-0 [dict get $d last_scanned]
        assert_equal count_reached [dict get $d status]
    }

    test {FILTER does not change the entries: all fields, order, duplicates and binary bytes} {
        r flushall
        set bin "a\x00b\xff\r\nc"
        r xadd s 1-0 f 1 f 2 other $bin z last
        r xadd s 2-0 f 2 other x
        set d [fdict [r xrange s - + FILTER {.f == "1"}]]
        # First occurrence of a duplicate field wins.
        set e [lindex [dict get $d entries] 0]
        assert_equal [list f 1 f 2 other $bin z last] [lindex $e 1]
        assert_equal 1 [llength [dict get $d entries]]
        # The second occurrence is not visible to the filter.
        set d [fdict [r xrange s - + FILTER {.f == "2"}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
        # Filter on binary data using substring.
        set d [fdict [r xrevrange s + - FILTER {.other == "x"}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
    }

    test {FILTER with large values and many fields} {
        r flushall
        set big [string repeat x 100000]
        r xadd s 1-0 big $big k small
        set args {}
        for {set i 0} {$i < 300} {incr i} {lappend args f$i v$i}
        r xadd s 2-0 {*}$args
        r xadd s 3-0 k other
        set d [fdict [r xrange s - + FILTER {.k == "small"}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        assert_equal [list big $big k small] [lindex [dict get $d entries] 0 1]
        set d [fdict [r xrange s - + FILTER {.f299 == "v299" and .f0 == "v0"}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
        assert_equal $args [lindex [dict get $d entries] 0 1]
        set d [fdict [r xrange s - + FILTER {"xxxx" in .big}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        # A field beyond the large value is still reachable.
        set d [fdict [r xrange s - + FILTER {.k == "other"}]]
        assert_equal {3-0} [entry_ids [dict get $d entries]]
    }

    test {FILTER values are strings, also when stored integer-encoded} {
        r flushall
        r xadd s 1-0 v 12345
        r xadd s 2-0 v 99
        r xadd s 3-0 v -7
        r xadd s 4-0 v 12345678901234
        set d [fdict [r xrange s - + FILTER {.v == "12345"}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.v > 12000}]]
        assert_equal {1-0 4-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.v == 12345}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.v < 0}]]
        assert_equal {3-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.v == "12345678901234"}]]
        assert_equal {4-0} [entry_ids [dict get $d entries]]
        # Returned bytes are unchanged.
        set d [fdict [r xrange s - + FILTER {.v == "12345"}]]
        assert_equal {v 12345} [lindex [dict get $d entries] 0 1]
        set d [fdict [r xrange s - + FILTER {.v == "-7"}]]
        assert_equal {v -7} [lindex [dict get $d entries] 0 1]
    }

    ########################################################################
    # Expression language
    ########################################################################

    test {FILTER expression language: comparisons, arithmetic, logic} {
        r flushall
        for {set i 1} {$i <= 10} {incr i} {
            r xadd s $i-0 a $i b [expr {$i * 2}] name item$i
        }
        proc ids_for {expr} {
            return [entry_ids [dict get [fdict [r xrange s - + FILTER $expr]] entries]]
        }
        assert_equal {3-0} [ids_for {.a == 3}]
        assert_equal [lreplace {1-0 2-0 3-0 4-0 5-0 6-0 7-0 8-0 9-0 10-0} 2 2] [ids_for {.a != 3}]
        assert_equal {9-0 10-0} [ids_for {.a > 8}]
        assert_equal {8-0 9-0 10-0} [ids_for {.a >= 8}]
        assert_equal {1-0 2-0} [ids_for {.a < 3}]
        assert_equal {1-0 2-0 3-0} [ids_for {.a <= 3}]
        assert_equal {3-0} [ids_for {.a + 1 == 4}]
        assert_equal {3-0} [ids_for {.a - 1 == 2}]
        assert_equal {4-0} [ids_for {.a * 2 == 8}]
        assert_equal {4-0} [ids_for {.b / 2 == 4}]
        assert_equal {5-0 10-0} [ids_for {.a % 5 == 0}]
        assert_equal {3-0} [ids_for {.a ** 2 == 9}]
        assert_equal {3-0} [ids_for {(.a + 1) * 2 == 8 and .a == 3}]
        assert_equal {1-0 10-0} [ids_for {.a == 1 or .a == 10}]
        assert_equal {1-0 10-0} [ids_for {.a == 1 || .a == 10}]
        assert_equal {1-0} [ids_for {.a == 1 && .b == 2}]
        assert_equal {} [ids_for {.a == 1 and .b == 3}]
        assert_equal {1-0 2-0 3-0} [ids_for {not (.a > 3)}]
        assert_equal {1-0 2-0 3-0} [ids_for {!(.a > 3)}]
        assert_equal {2-0 4-0} [ids_for {.a in [2, 4]}]
        assert_equal {2-0 4-0} [ids_for {.name in ["item2","item4"]}]
        assert_equal {10-0} [ids_for {"m10" in .name}]
        assert_equal {1-0 10-0} [ids_for {"m1" in .name}]
        assert_equal {5-0} [ids_for {.name == "item5"}]
        assert_equal {} [ids_for {.name == "ITEM5"}]
        assert_equal 10 [llength [ids_for {1 == 1}]]
    }

    test {FILTER: missing selector rejects the entry without short-circuit} {
        r flushall
        r xadd s 1-0 region eu
        r xadd s 2-0 region eu missing 1
        r xadd s 3-0 other x
        set d [fdict [r xrange s - + FILTER {.region == "eu" or .missing == 1}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.missing == 1 or .region == "eu"}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
        # Entries without the selector are rejected even under 'not'.
        set d [fdict [r xrange s - + FILTER {not (.missing == 5)}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.missing == 0}]]
        assert_equal {} [entry_ids [dict get $d entries]]
    }

    test {FILTER: failed numeric conversion is treated as zero} {
        r flushall
        r xadd s 1-0 amount not-a-number
        r xadd s 2-0 amount 5
        set d [fdict [r xrange s - + FILTER {.amount == 0}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.amount + 1 == 1}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        # Two strings compare as strings.
        set d [fdict [r xrange s - + FILTER {.amount == "not-a-number"}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.amount != "not-a-number"}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
    }

    test {FILTER substring and array membership} {
        r flushall
        r xadd s 1-0 message "disk error on node 3" region eu
        r xadd s 2-0 message "all good" region us
        r xadd s 3-0 message "fatal Error" region ap
        set d [fdict [r xrange s - + FILTER {"error" in .message}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.region in ["eu","us"]}]]
        assert_equal {1-0 2-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {not (.region in ["eu","us"])}]]
        assert_equal {3-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {"error" in .message and .region == "eu"}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
    }

    test {Invalid FILTER expressions error before scanning, also for missing keys} {
        r flushall
        r xadd s 1-0 a 1
        foreach cmd {
            {xrange s - + FILTER {.a ===}}
            {xrange nokey - + FILTER {.a ===}}
            {xrevrange s + - FILTER {.a ===}}
            {xrevrange nokey + - FILTER {.a ===}}
            {xread FILTER {.a ===} STREAMS s 0}
            {xread FILTER {.a ===} STREAMS nokey 0}
            {xread BLOCK 0 FILTER {.a ===} STREAMS nokey $}
            {xrange s - + FILTER {(.a == 1}}
            {xrange s - + FILTER {}}
        } {
            assert_error {ERR syntax error in FILTER expression near:*} {r {*}$cmd}
        }
        assert_equal 0 [s blocked_clients]
    }

    test {FILTER expression with embedded NUL byte is rejected} {
        r flushall
        r xadd s 1-0 a 1
        set expr ".a == \"x\x00y\""
        assert_error {ERR FILTER expression must not contain NUL bytes} {r xrange s - + FILTER $expr}
        assert_error {ERR FILTER expression must not contain NUL bytes} {r xrange nokey - + FILTER $expr}
        assert_error {ERR FILTER expression must not contain NUL bytes} {r xrevrange nokey + - FILTER $expr}
        assert_error {ERR FILTER expression must not contain NUL bytes} {r xread FILTER $expr STREAMS nokey 0}
        assert_error {ERR FILTER expression must not contain NUL bytes} {r xread BLOCK 0 FILTER $expr STREAMS s $}
    }

    test {FILTER on a non-stream key returns WRONGTYPE} {
        r flushall
        r set str x
        assert_error {WRONGTYPE*} {r xrange str - + FILTER {.a == 1}}
        assert_error {WRONGTYPE*} {r xrevrange str + - FILTER {.a == 1}}
        assert_error {WRONGTYPE*} {r xread FILTER {.a == 1} STREAMS str 0}
        # Unfiltered behaviour is unchanged.
        assert_error {WRONGTYPE*} {r xrange str - +}
    }

    ########################################################################
    # MAXSCAN
    ########################################################################

    test {MAXSCAN argument validation} {
        r flushall
        r xadd s 1-0 a 1
        assert_error {ERR MAXSCAN requires the FILTER option} {r xrange s - + MAXSCAN 5}
        assert_error {ERR MAXSCAN requires the FILTER option} {r xrevrange s + - MAXSCAN 5}
        assert_error {ERR MAXSCAN requires the FILTER option} {r xread MAXSCAN 5 STREAMS s 0}
        assert_error {ERR MAXSCAN must be a positive integer} {r xrange s - + FILTER {.a == 1} MAXSCAN 0}
        assert_error {ERR MAXSCAN must be a positive integer} {r xrange s - + FILTER {.a == 1} MAXSCAN -1}
        assert_error {ERR MAXSCAN must be a positive integer} {r xrevrange s + - FILTER {.a == 1} MAXSCAN 0}
        assert_error {ERR MAXSCAN must be a positive integer} {r xread FILTER {.a == 1} MAXSCAN 0 STREAMS s 0}
        assert_error {ERR MAXSCAN must be a positive integer} {r xread FILTER {.a == 1} MAXSCAN -5 STREAMS s 0}
        assert_error {ERR value is not an integer or out of range} {r xrange s - + FILTER {.a == 1} MAXSCAN abc}
        assert_error {ERR value is not an integer or out of range} {r xread FILTER {.a == 1} MAXSCAN 1.5 STREAMS s 0}
    }

    test {XREADGROUP rejects FILTER and MAXSCAN} {
        r flushall
        r xadd s 1-0 a 1
        r xgroup create s g 0
        assert_error {ERR*FILTER*XREADGROUP*} {r xreadgroup group g c FILTER {.a == 1} STREAMS s >}
        assert_error {ERR*MAXSCAN*XREADGROUP*} {r xreadgroup group g c MAXSCAN 5 STREAMS s >}
        assert_error {ERR*} {r xreadgroup group g c FILTER {.a == 1} MAXSCAN 5 STREAMS s >}
        # Plain XREADGROUP still works.
        set res [r xreadgroup group g c STREAMS s >]
        assert_equal {{s {{1-0 {a 1}}}}} $res
    }

    test {Default MAXSCAN is 1000} {
        r flushall
        r config set stream-node-max-entries 100
        for {set i 1} {$i <= 1200} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s - + FILTER {.n < 0}]]
        assert_equal {} [dict get $d entries]
        assert_equal 1000-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        set d [fdict [r xrevrange s + - FILTER {.n < 0}]]
        assert_equal 201-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        r config set stream-node-max-entries 100
    }

    test {MAXSCAN counts rejected entries; budget_exhausted resume with exclusive start} {
        r flushall
        for {set i 1} {$i <= 10} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s - + FILTER {.n % 4 == 0} MAXSCAN 5]]
        assert_equal {4-0} [entry_ids [dict get $d entries]]
        assert_equal 5-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        set d [fdict [r xrange s (5-0 + FILTER {.n % 4 == 0} MAXSCAN 5]]
        assert_equal {8-0} [entry_ids [dict get $d entries]]
        assert_equal 10-0 [dict get $d last_scanned]
        # Budget ends exactly at the last entry: no lookahead.
        assert_equal budget_exhausted [dict get $d status]
        set d [fdict [r xrange s (10-0 + FILTER {.n % 4 == 0} MAXSCAN 5]]
        assert_equal {} [dict get $d entries]
        assert_equal {} [dict get $d last_scanned]
        assert_equal exhausted [dict get $d status]
    }

    test {MAXSCAN takes precedence over COUNT when both hit on the same entry} {
        r flushall
        for {set i 1} {$i <= 10} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s - + COUNT 3 MAXSCAN 3 FILTER {.n >= 0}]]
        assert_equal {1-0 2-0 3-0} [entry_ids [dict get $d entries]]
        assert_equal 3-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        set d [fdict [r xrevrange s + - COUNT 3 MAXSCAN 3 FILTER {.n >= 0}]]
        assert_equal {10-0 9-0 8-0} [entry_ids [dict get $d entries]]
        assert_equal budget_exhausted [dict get $d status]
        # COUNT reached strictly before the budget.
        set d [fdict [r xrange s - + COUNT 2 MAXSCAN 3 FILTER {.n >= 0}]]
        assert_equal count_reached [dict get $d status]
        # Budget strictly before COUNT.
        set d [fdict [r xrange s - + COUNT 5 MAXSCAN 3 FILTER {.n >= 0}]]
        assert_equal budget_exhausted [dict get $d status]
    }

    test {MAXSCAN exactly the stream size is still budget_exhausted, continuation is exhausted (both directions)} {
        r flushall
        for {set i 1} {$i <= 6} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s - + FILTER {.n > 100} MAXSCAN 6]]
        assert_equal budget_exhausted [dict get $d status]
        assert_equal 6-0 [dict get $d last_scanned]
        set d [fdict [r xrange s (6-0 + FILTER {.n > 100} MAXSCAN 6]]
        assert_equal exhausted [dict get $d status]
        assert_equal {} [dict get $d last_scanned]
        set d [fdict [r xrevrange s + - FILTER {.n > 100} MAXSCAN 6]]
        assert_equal budget_exhausted [dict get $d status]
        assert_equal 1-0 [dict get $d last_scanned]
        set d [fdict [r xrevrange s (1-0 - FILTER {.n > 100} MAXSCAN 6]]
        assert_equal exhausted [dict get $d status]
        assert_equal {} [dict get $d last_scanned]
        # One more than the stream: exhausted right away.
        set d [fdict [r xrange s - + FILTER {.n > 100} MAXSCAN 7]]
        assert_equal exhausted [dict get $d status]
        assert_equal 6-0 [dict get $d last_scanned]
    }

    test {Tombstones (XDEL) are counted against MAXSCAN and can be last_scanned} {
        r flushall
        r config set stream-node-max-entries 100
        for {set i 1} {$i <= 10} {incr i} {r xadd s $i-0 n $i}
        r xdel s 3-0 4-0 5-0
        # Sanity: deleted entries are never returned.
        set d [fdict [r xrange s - + FILTER {.n >= 0}]]
        assert_equal {1-0 2-0 6-0 7-0 8-0 9-0 10-0} [entry_ids [dict get $d entries]]
        assert_equal exhausted [dict get $d status]
        # Budget of 4 is consumed by 1,2 and two tombstones.
        set d [fdict [r xrange s - + FILTER {.n >= 0} MAXSCAN 4]]
        assert_equal {1-0 2-0} [entry_ids [dict get $d entries]]
        assert_equal 4-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        # Reverse: 10,9,8,7,6 are live, then tombstones 5,4.
        set d [fdict [r xrevrange s + - FILTER {.n >= 0} MAXSCAN 7]]
        assert_equal {10-0 9-0 8-0 7-0 6-0} [entry_ids [dict get $d entries]]
        assert_equal 4-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        # Resuming from a tombstone id works.
        set d [fdict [r xrange s (4-0 + FILTER {.n >= 0} MAXSCAN 100]]
        assert_equal {6-0 7-0 8-0 9-0 10-0} [entry_ids [dict get $d entries]]
        assert_equal exhausted [dict get $d status]
    }

    test {Paging with small MAXSCAN across a few thousand entries, both directions} {
        r flushall
        r config set stream-node-max-entries 64
        fill_mixed s 3000
        set filter {.region == "eu" and .n > 100}
        set expected {}
        for {set i 1} {$i <= 3000} {incr i} {
            if {$i % 3 == 0 && $i > 100} {lappend expected $i-0}
        }
        foreach maxscan {1 7 64 333 1000} {
            lassign [page_all fwd s $maxscan $filter] ids pages
            assert_equal $expected $ids "forward maxscan $maxscan"
            assert {$pages >= 3000 / $maxscan}
            lassign [page_all rev s $maxscan $filter] ids pages
            assert_equal [lreverse $expected] $ids "reverse maxscan $maxscan"
            assert {$pages >= 3000 / $maxscan}
        }
        # Same data, after deleting a bunch of entries (tombstones in the mix).
        for {set i 2} {$i <= 3000} {incr i 7} {r xdel s $i-0}
        set expected {}
        for {set i 1} {$i <= 3000} {incr i} {
            if {$i % 3 == 0 && $i > 100 && ($i < 2 || ($i - 2) % 7 != 0)} {lappend expected $i-0}
        }
        foreach maxscan {5 250} {
            lassign [page_all fwd s $maxscan $filter] ids pages
            assert_equal $expected $ids "forward after xdel maxscan $maxscan"
            lassign [page_all rev s $maxscan $filter] ids pages
            assert_equal [lreverse $expected] $ids "reverse after xdel maxscan $maxscan"
        }
        r config set stream-node-max-entries 100
    }

    test {Entries with the same and with different field layouts both filter correctly} {
        r flushall
        r config set stream-node-max-entries 4
        # Node 1: identical field sets. Node 2: different sets and orders.
        r xadd s 1-0 a 1 b 2
        r xadd s 2-0 a 3 b 4
        r xadd s 3-0 b 5 a 6
        r xadd s 4-0 a 7
        r xadd s 5-0 c 8 a 9
        r xadd s 6-0 a 10 b 11 c 12
        r xadd s 7-0 a 13 b 14
        r xadd s 8-0 z 1
        set d [fdict [r xrange s - + FILTER {.a > 5}]]
        assert_equal {3-0 4-0 5-0 6-0 7-0} [entry_ids [dict get $d entries]]
        assert_equal {b 5 a 6} [lindex [dict get $d entries] 0 1]
        assert_equal {c 8 a 9} [lindex [dict get $d entries] 2 1]
        set d [fdict [r xrevrange s + - FILTER {.b > 4}]]
        assert_equal {7-0 6-0 3-0} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.c == 12 or .z == 1}]]
        assert_equal {} [entry_ids [dict get $d entries]]
        set d [fdict [r xrange s - + FILTER {.z == 1}]]
        assert_equal {8-0} [entry_ids [dict get $d entries]]
        r config set stream-node-max-entries 100
    }

    test {FILTER over many listpack nodes (stream-node-max-entries 4) with MAXSCAN} {
        r flushall
        r config set stream-node-max-entries 4
        for {set i 1} {$i <= 40} {incr i} {r xadd s $i-0 n $i}
        set d [fdict [r xrange s - + FILTER {.n % 10 == 0} MAXSCAN 15]]
        assert_equal {10-0} [entry_ids [dict get $d entries]]
        assert_equal 15-0 [dict get $d last_scanned]
        set d [fdict [r xrevrange s + - FILTER {.n % 10 == 0} MAXSCAN 15]]
        assert_equal {40-0 30-0} [entry_ids [dict get $d entries]]
        assert_equal 26-0 [dict get $d last_scanned]
        assert_equal budget_exhausted [dict get $d status]
        r config set stream-node-max-entries 100
    }

    test {Unfiltered XRANGE/XREVRANGE/XREAD replies are unchanged} {
        r flushall
        r xadd s 1-0 a 1
        r xadd s 2-0 a 2
        assert_equal {{1-0 {a 1}} {2-0 {a 2}}} [r xrange s - +]
        assert_equal {{2-0 {a 2}} {1-0 {a 1}}} [r xrevrange s + -]
        assert_equal {{1-0 {a 1}}} [r xrange s - + COUNT 1]
        assert_equal {} [r xrange nokey - +]
        assert_equal {{s {{1-0 {a 1}} {2-0 {a 2}}}}} [r xread STREAMS s 0]
        assert_equal {{s {{2-0 {a 2}}}}} [r xread COUNT 1 STREAMS s 1-0]
        assert_equal {} [r xread STREAMS s 2-0]
        assert_equal {} [r xread STREAMS nokey 0]
        assert_equal {} [r xread BLOCK 10 STREAMS s $]
        assert_equal {{s {{1-0 {a 1}} {2-0 {a 2}}}}} [r xread MAXCOUNT 5 STREAMS s 0]
        assert_equal {{s {{1-0 {a 1}}}}} [r xread MAXCOUNT 1 STREAMS s 0]
        assert_equal {{s {{1-0 {a 1}}}}} [r xread MAXSIZE 1 STREAMS s 0]
        # RESP3: unfiltered XREAD stays a map of key => entries, not an envelope.
        r hello 3
        set res [r xread STREAMS s 0]
        r hello 2
        assert_equal {s} [dict keys $res]
        assert_equal {{1-0 {a 1}} {2-0 {a 2}}} [dict get $res s]
        # Filtered reads on the same data still work.
        set d [fdict [r xrange s - + FILTER {.a == 2}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
    }

    ########################################################################
    # XREAD (non-blocking)
    ########################################################################

    test {XREAD FILTER reply shape and key order} {
        r flushall
        r xadd s 1-0 region eu
        r xadd s 2-0 region us
        set raw [r xread FILTER {.region == "eu"} STREAMS s 0]
        assert_equal {streams status} [dict keys [fdict $raw]]
        assert_equal streams [lindex $raw 0]
        set d [fdict $raw]
        assert_equal 1 [llength [dict get $d streams]]
        set s [fdict [lindex [dict get $d streams] 0]]
        assert_equal {key entries last_scanned} [dict keys $s]
        assert_equal s [dict get $s key]
        assert_equal {{1-0 {region eu}}} [dict get $s entries]
        assert_equal 2-0 [dict get $s last_scanned]
        assert_equal caught_up [dict get $d status]
    }

    test {XREAD FILTER envelope in RESP3 matches RESP2 content} {
        r flushall
        r xadd s 1-0 region eu
        r xadd s 2-0 region us
        set r2 [xread_streams [r xread FILTER {.region == "eu"} STREAMS s 0]]
        r hello 3
        set raw3 [r xread FILTER {.region == "eu"} STREAMS s 0]
        r hello 2
        set r3 [xread_streams $raw3]
        assert_equal $r2 $r3
        assert_equal caught_up [dict get $raw3 status]
        foreach {proto header} {2 {*4} 3 {%2}} {
            # With --force-resp3 the test client turns HELLO 2 into HELLO 3.
            if {$::force_resp3 && $proto == 2} continue
            set rd [redis_deferring_client]
            $rd hello $proto
            $rd read
            $rd readraw 1
            $rd xread FILTER {.region == "eu"} STREAMS s 0
            assert_equal $header [$rd read]
            $rd close
        }
    }

    test {XREAD FILTER with no match returns an envelope, not nil} {
        r flushall
        r xadd s 1-0 a 1
        set res [r xread FILTER {.a == 99} STREAMS s 0]
        assert {$res ne {}}
        set d [fdict $res]
        set s [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 1-0 [dict get $s last_scanned]
        assert_equal caught_up [dict get $d status]
        # Nothing new after the last id.
        set d [fdict [r xread FILTER {.a == 99} STREAMS s 1-0]]
        set s [lindex [xread_streams [r xread FILTER {.a == 99} STREAMS s 1-0]] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 1-0 [dict get $s last_scanned]
        assert_equal caught_up [dict get $d status]
    }

    test {XREAD FILTER last_scanned for absent, empty and unvisited streams} {
        r flushall
        r xadd e 5-0 a 1
        r xdel e 5-0
        r xadd s 1-0 a 1
        set res [r xread FILTER {.a == 1} STREAMS nokey e s $ $ 0]
        set streams [xread_streams $res]
        assert_equal 3 [llength $streams]
        assert_equal nokey [dict get [lindex $streams 0] key]
        assert_equal {} [dict get [lindex $streams 0] entries]
        assert_equal 0-0 [dict get [lindex $streams 0] last_scanned]
        assert_equal e [dict get [lindex $streams 1] key]
        assert_equal 5-0 [dict get [lindex $streams 1] last_scanned]
        assert_equal s [dict get [lindex $streams 2] key]
        assert_equal {{1-0 {a 1}}} [dict get [lindex $streams 2] entries]
        assert_equal caught_up [dict get [fdict $res] status]
        # '0' as input resolves to 0-0.
        set streams [xread_streams [r xread FILTER {.a == 1} STREAMS nokey 0]]
        assert_equal 0-0 [dict get [lindex $streams 0] last_scanned]
    } {undefined} {cluster:skip}

    test {XREAD FILTER with $ resolves to the stream last generated ID} {
        r flushall
        r xadd s 1-0 a 1
        r xadd s 2-0 a 1
        r xdel s 2-0
        set d [fdict [r xread FILTER {.a == 1} STREAMS s $]]
        set s [lindex [xread_streams [r xread FILTER {.a == 1} STREAMS s $]] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 2-0 [dict get $s last_scanned]
        assert_equal caught_up [dict get $d status]
    }

    test {XREAD FILTER with + examines the last live entry} {
        r flushall
        r xadd s 1-0 a 1
        r xadd s 5-0 a 2
        set res [r xread FILTER {.a == 2} STREAMS s +]
        set s [lindex [xread_streams $res] 0]
        assert_equal {{5-0 {a 2}}} [dict get $s entries]
        assert_equal 5-0 [dict get $s last_scanned]
        assert_equal caught_up [dict get [fdict $res] status]
        # The last entry is rejected: still examined, still reported.
        set res [r xread FILTER {.a == 1} STREAMS s +]
        set s [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 5-0 [dict get $s last_scanned]
        # With MAXSCAN 1 the budget is spent on that single entry.
        set res [r xread FILTER {.a == 1} MAXSCAN 1 STREAMS s +]
        set s [lindex [xread_streams $res] 0]
        assert_equal 5-0 [dict get $s last_scanned]
        assert_equal budget_exhausted [dict get [fdict $res] status]
    }

    test {XREAD FILTER COUNT is per stream, MAXCOUNT is across streams} {
        r flushall
        for {set i 1} {$i <= 5} {incr i} {
            r xadd a $i-0 n $i
            r xadd b $i-0 n $i
        }
        set res [r xread COUNT 2 FILTER {.n > 0} STREAMS a b 0 0]
        set streams [xread_streams $res]
        assert_equal {1-0 2-0} [entry_ids [dict get [lindex $streams 0] entries]]
        assert_equal 2-0 [dict get [lindex $streams 0] last_scanned]
        assert_equal {1-0 2-0} [entry_ids [dict get [lindex $streams 1] entries]]
        assert_equal 2-0 [dict get [lindex $streams 1] last_scanned]
        assert_equal result_limit [dict get [fdict $res] status]

        set res [r xread MAXCOUNT 3 FILTER {.n > 0} STREAMS a b 0 0]
        set streams [xread_streams $res]
        assert_equal {1-0 2-0 3-0} [entry_ids [dict get [lindex $streams 0] entries]]
        assert_equal {} [entry_ids [dict get [lindex $streams 1] entries]]
        assert_equal result_limit [dict get [fdict $res] status]

        set res [r xread COUNT 2 MAXCOUNT 3 FILTER {.n > 0} STREAMS a b 0 0]
        set streams [xread_streams $res]
        assert_equal {1-0 2-0} [entry_ids [dict get [lindex $streams 0] entries]]
        assert_equal {1-0} [entry_ids [dict get [lindex $streams 1] entries]]
        assert_equal result_limit [dict get [fdict $res] status]
        # Total never exceeds MAXCOUNT.
        set total 0
        foreach s $streams {incr total [llength [dict get $s entries]]}
        assert_equal 3 $total
    } {undefined} {cluster:skip}

    test {XREAD FILTER MAXSIZE limits the reply but always allows one entry} {
        r flushall
        for {set i 1} {$i <= 6} {incr i} {r xadd a $i-0 n $i payload [string repeat x 1000]}
        set res [r xread MAXSIZE 1 FILTER {.n > 0} STREAMS a 0]
        set s [lindex [xread_streams $res] 0]
        assert_equal {1-0} [entry_ids [dict get $s entries]]
        assert_equal 1-0 [dict get $s last_scanned]
        assert_equal result_limit [dict get [fdict $res] status]
        # A few entries fit in ~2500 bytes; far fewer than all six.
        set res [r xread MAXSIZE 2500 FILTER {.n > 0} STREAMS a 0]
        set s [lindex [xread_streams $res] 0]
        set n [llength [dict get $s entries]]
        assert {$n >= 1 && $n < 6}
        assert_equal result_limit [dict get [fdict $res] status]
        # Large limit: everything.
        set res [r xread MAXSIZE 1000000 FILTER {.n > 0} STREAMS a 0]
        set s [lindex [xread_streams $res] 0]
        assert_equal 6 [llength [dict get $s entries]]
        assert_equal caught_up [dict get [fdict $res] status]
    }

    test {XREAD FILTER MAXSCAN is shared by streams in argument order} {
        r flushall
        for {set i 1} {$i <= 3} {incr i} {r xadd a $i-0 n 0}
        for {set i 1} {$i <= 3} {incr i} {r xadd b $i-0 n [expr {$i == 2}]}
        # Budget of 4: all of a, then only b 1-0.
        set res [r xread FILTER {.n == 1} MAXSCAN 4 STREAMS a b 0 0]
        set streams [xread_streams $res]
        assert_equal 3-0 [dict get [lindex $streams 0] last_scanned]
        assert_equal 1-0 [dict get [lindex $streams 1] last_scanned]
        assert_equal {} [dict get [lindex $streams 1] entries]
        assert_equal budget_exhausted [dict get [fdict $res] status]
        # Budget of 3: consumed by a; b is unvisited and keeps its input id.
        set res [r xread FILTER {.n == 1} MAXSCAN 3 STREAMS a b 0 0-0]
        set streams [xread_streams $res]
        assert_equal 3-0 [dict get [lindex $streams 0] last_scanned]
        assert_equal 0-0 [dict get [lindex $streams 1] last_scanned]
        assert_equal b [dict get [lindex $streams 1] key]
        assert_equal budget_exhausted [dict get [fdict $res] status]
        set res [r xread FILTER {.n == 1} MAXSCAN 3 STREAMS a b 0 1-0]
        set streams [xread_streams $res]
        assert_equal 1-0 [dict get [lindex $streams 1] last_scanned]
        # Budget of 5: reaches b's 2-0 match.
        set res [r xread FILTER {.n == 1} MAXSCAN 5 STREAMS a b 0 0]
        set streams [xread_streams $res]
        assert_equal {2-0} [entry_ids [dict get [lindex $streams 1] entries]]
        assert_equal 2-0 [dict get [lindex $streams 1] last_scanned]
        assert_equal budget_exhausted [dict get [fdict $res] status]
        # Budget exhaustion takes precedence over result_limit.
        set res [r xread COUNT 1 FILTER {.n == 1} MAXSCAN 5 STREAMS a b 0 0]
        assert_equal budget_exhausted [dict get [fdict $res] status]
        # Plenty of budget.
        set res [r xread FILTER {.n == 1} MAXSCAN 100 STREAMS a b 0 0]
        assert_equal caught_up [dict get [fdict $res] status]
    } {undefined} {cluster:skip}

    test {XREAD FILTER with a duplicate key in STREAMS} {
        r flushall
        for {set i 1} {$i <= 3} {incr i} {r xadd a $i-0 n $i}
        set res [r xread FILTER {.n > 0} STREAMS a a 0 2-0]
        set streams [xread_streams $res]
        assert_equal 2 [llength $streams]
        assert_equal a [dict get [lindex $streams 0] key]
        assert_equal a [dict get [lindex $streams 1] key]
        assert_equal {1-0 2-0 3-0} [entry_ids [dict get [lindex $streams 0] entries]]
        assert_equal {3-0} [entry_ids [dict get [lindex $streams 1] entries]]
        assert_equal caught_up [dict get [fdict $res] status]
        # Shared budget applies to the duplicate too.
        set res [r xread FILTER {.n > 0} MAXSCAN 4 STREAMS a a 0 0]
        set streams [xread_streams $res]
        assert_equal 3-0 [dict get [lindex $streams 0] last_scanned]
        assert_equal 1-0 [dict get [lindex $streams 1] last_scanned]
        assert_equal budget_exhausted [dict get [fdict $res] status]
    }

    test {XREAD FILTER paging with MAXSCAN over two streams resumes from last_scanned} {
        r flushall
        r config set stream-node-max-entries 16
        fill_mixed a 400
        fill_mixed b 250
        set filter {.region == "eu" and .n % 2 == 0}
        set exp_a {}
        set exp_b {}
        for {set i 1} {$i <= 400} {incr i} {if {$i % 3 == 0 && $i % 2 == 0} {lappend exp_a $i-0}}
        for {set i 1} {$i <= 250} {incr i} {if {$i % 3 == 0 && $i % 2 == 0} {lappend exp_b $i-0}}
        foreach maxscan {1 9 100} {
            set ids [list 0 0]
            set got_a {}
            set got_b {}
            set iter 0
            while {1} {
                set res [r xread FILTER $filter MAXSCAN $maxscan STREAMS a b {*}$ids]
                set streams [xread_streams $res]
                lappend got_a {*}[entry_ids [dict get [lindex $streams 0] entries]]
                lappend got_b {*}[entry_ids [dict get [lindex $streams 1] entries]]
                set ids [list [dict get [lindex $streams 0] last_scanned] [dict get [lindex $streams 1] last_scanned]]
                if {[dict get [fdict $res] status] eq "caught_up"} break
                assert_equal budget_exhausted [dict get [fdict $res] status]
                if {[incr iter] > 10000} {fail "no progress"}
            }
            assert_equal $exp_a $got_a "stream a maxscan $maxscan"
            assert_equal $exp_b $got_b "stream b maxscan $maxscan"
            assert {$iter >= 650 / $maxscan - 1}
        }
        r config set stream-node-max-entries 100
    } {undefined} {cluster:skip}

    test {XREAD FILTER MAXSCAN counts tombstones} {
        r flushall
        r config set stream-node-max-entries 100
        for {set i 1} {$i <= 8} {incr i} {r xadd s $i-0 n $i}
        r xdel s 3-0 4-0
        set res [r xread FILTER {.n > 100} MAXSCAN 4 STREAMS s 0]
        set s [lindex [xread_streams $res] 0]
        assert_equal 4-0 [dict get $s last_scanned]
        assert_equal budget_exhausted [dict get [fdict $res] status]
    }

    test {XREAD FILTER in MULTI/EXEC returns immediately instead of blocking} {
        r flushall
        r xadd s 1-0 a 1
        r multi
        r xread BLOCK 0 FILTER {.a == 2} STREAMS s $
        r xread BLOCK 0 FILTER {.a == 2} STREAMS nokey $
        set res [r exec]
        assert_equal 2 [llength $res]
        foreach item $res {
            assert_equal caught_up [dict get [fdict $item] status]
            assert_equal {} [dict get [lindex [xread_streams $item] 0] entries]
        }
        assert_equal 1-0 [dict get [lindex [xread_streams [lindex $res 0]] 0] last_scanned]
        assert_equal 0-0 [dict get [lindex [xread_streams [lindex $res 1]] 0] last_scanned]
        assert_equal 0 [s blocked_clients]
    } {undefined} {cluster:skip}

    test {XREAD FILTER inside a Lua script does not block} {
        r flushall
        r xadd s 1-0 a 1
        set res [r eval {return redis.call('xread','block','0','filter','.a == 2','streams','s','$')} 0]
        assert_equal caught_up [dict get [fdict $res] status]
        set res [r eval {return redis.call('xread','filter','.a == 1','streams','s','0')} 0]
        assert_equal {{1-0 {a 1}}} [dict get [lindex [xread_streams $res] 0] entries]
        assert_equal 0 [s blocked_clients]
    }

    ########################################################################
    # XREAD blocking
    ########################################################################

    test {Blocking XREAD FILTER: matching XADD delivers the entry, non-matching does not unblock} {
        r flushall
        r xadd s 1-0 region us
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.region == "eu"} STREAMS s $
        wait_for_blocked_client
        r xadd s 2-0 region us
        r xadd s 3-0 region ap
        # Still blocked.
        after 50
        assert_equal 1 [s blocked_clients]
        r xadd s 4-0 region eu
        set res [$rd read]
        set s [lindex [xread_streams $res] 0]
        assert_equal s [dict get $s key]
        assert_equal {{4-0 {region eu}}} [dict get $s entries]
        assert_equal 4-0 [dict get $s last_scanned]
        assert_equal caught_up [dict get [fdict $res] status]
        assert_equal 0 [s blocked_clients]
        $rd close
    }

    test {Blocking XREAD FILTER on an absent key} {
        r flushall
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.a == 1} STREAMS s $
        wait_for_blocked_client
        r xadd s 1-0 a 2
        after 50
        assert_equal 1 [s blocked_clients]
        r xadd s 2-0 a 1
        set res [$rd read]
        set s [lindex [xread_streams $res] 0]
        assert_equal {{2-0 {a 1}}} [dict get $s entries]
        assert_equal caught_up [dict get [fdict $res] status]
        $rd close
    }

    test {Blocking XREAD FILTER timeout envelope reflects rejected entries} {
        r flushall
        r xadd s 1-0 region us
        set rd [redis_deferring_client]
        $rd xread BLOCK 1500 FILTER {.region == "eu"} STREAMS s $
        wait_for_blocked_client
        r xadd s 2-0 region us
        r xadd s 3-0 region ap
        set res [$rd read]
        set s [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 3-0 [dict get $s last_scanned]
        assert_equal timeout [dict get [fdict $res] status]
        $rd close
    }

    test {Blocking XREAD FILTER timeout without any activity} {
        r flushall
        r xadd s 1-0 a 1
        set res [r xread BLOCK 50 FILTER {.a == 2} STREAMS s $ ]
        set s [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 1-0 [dict get $s last_scanned]
        assert_equal timeout [dict get [fdict $res] status]
        set res [r xread BLOCK 50 FILTER {.a == 2} STREAMS nokey $ ]
        set s [lindex [xread_streams $res] 0]
        assert_equal 0-0 [dict get $s last_scanned]
        assert_equal timeout [dict get [fdict $res] status]
        # RESP3
        r hello 3
        set res [r xread BLOCK 50 FILTER {.a == 2} STREAMS s $]
        r hello 2
        assert_equal timeout [dict get $res status]
    }

    test {Blocking XREAD FILTER with data available does not block} {
        r flushall
        r xadd s 1-0 a 1
        set res [r xread BLOCK 5000 FILTER {.a == 1} STREAMS s 0]
        assert_equal caught_up [dict get [fdict $res] status]
        # Rejected-only entries available + budget left: it does block (and times out).
        set res [r xread BLOCK 50 FILTER {.a == 2} STREAMS s 0]
        set s [lindex [xread_streams $res] 0]
        assert_equal 1-0 [dict get $s last_scanned]
        assert_equal timeout [dict get [fdict $res] status]
    }

    test {Blocking XREAD FILTER wakeups consume the MAXSCAN budget} {
        r flushall
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.region == "eu"} MAXSCAN 3 STREAMS s $
        wait_for_blocked_client
        r xadd s 1-0 region us
        r xadd s 2-0 region us
        after 50
        assert_equal 1 [s blocked_clients]
        r xadd s 3-0 region us
        set res [$rd read]
        set s [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 3-0 [dict get $s last_scanned]
        assert_equal budget_exhausted [dict get [fdict $res] status]
        assert_equal 0 [s blocked_clients]
        $rd close
    }

    test {Blocking XREAD FILTER MAXSCAN: match inside the budget is delivered} {
        r flushall
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.region == "eu"} MAXSCAN 3 STREAMS s $
        wait_for_blocked_client
        r xadd s 1-0 region us
        r xadd s 2-0 region eu
        set res [$rd read]
        set s [lindex [xread_streams $res] 0]
        assert_equal {{2-0 {region eu}}} [dict get $s entries]
        assert_equal caught_up [dict get [fdict $res] status]
        $rd close
    }

    test {Blocking XREAD FILTER: the timeout is not restarted by wakeups} {
        r flushall
        set rd [redis_deferring_client]
        set start [clock milliseconds]
        $rd xread BLOCK 2000 FILTER {.region == "eu"} STREAMS s $
        wait_for_blocked_client
        after 700
        r xadd s 1-0 region us
        set res [$rd read]
        set elapsed [expr {[clock milliseconds] - $start}]
        assert_equal timeout [dict get [fdict $res] status]
        set s [lindex [xread_streams $res] 0]
        assert_equal 1-0 [dict get $s last_scanned]
        # Restarting the timeout would give >= 2700ms.
        assert_range $elapsed 1900 2600
        $rd close
    }

    test {Blocking XREAD FILTER with multiple streams, wake on the second} {
        r flushall
        r xadd a 1-0 n 1
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.n > 5} STREAMS a b $ $
        wait_for_blocked_client
        r xadd b 1-0 n 1
        r xadd a 2-0 n 2
        after 50
        assert_equal 1 [s blocked_clients]
        r xadd b 2-0 n 9
        set res [$rd read]
        set streams [xread_streams $res]
        assert_equal a [dict get [lindex $streams 0] key]
        assert_equal b [dict get [lindex $streams 1] key]
        assert_equal {} [dict get [lindex $streams 0] entries]
        assert_equal {{2-0 {n 9}}} [dict get [lindex $streams 1] entries]
        assert_equal caught_up [dict get [fdict $res] status]
        $rd close
    } {undefined} {cluster:skip}

    test {Blocking XREAD FILTER: CLIENT UNBLOCK TIMEOUT returns a timeout envelope} {
        r flushall
        r xadd s 1-0 a 1
        set rd [redis_deferring_client]
        $rd client id
        set id [$rd read]
        $rd xread BLOCK 0 FILTER {.a == 2} STREAMS s $
        wait_for_blocked_client
        r xadd s 2-0 a 3
        assert_equal 1 [r client unblock $id timeout]
        set res [$rd read]
        set s [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $s entries]
        assert_equal 2-0 [dict get $s last_scanned]
        assert_equal timeout [dict get [fdict $res] status]
        $rd close
    }

    test {Blocking XREAD FILTER: CLIENT UNBLOCK ERROR} {
        r flushall
        set rd [redis_deferring_client]
        $rd client id
        set id [$rd read]
        $rd xread BLOCK 0 FILTER {.a == 2} STREAMS s $
        wait_for_blocked_client
        assert_equal 1 [r client unblock $id error]
        assert_error {UNBLOCKED*} {$rd read}
        assert_equal 0 [s blocked_clients]
        $rd close
    }

    test {Blocked filtered XREAD clients can be closed or killed without issues} {
        r flushall
        r xadd s 1-0 a 1
        # Close the connection while blocked.
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.a == 2} STREAMS s $
        wait_for_blocked_client
        $rd close
        wait_for_blocked_clients_count 0
        r xadd s 2-0 a 2
        assert_equal PONG [r ping]
        # CLIENT KILL a blocked client.
        set rd [redis_deferring_client]
        $rd client setname victim
        $rd read
        $rd xread BLOCK 0 FILTER {.a == 2} STREAMS s $
        wait_for_blocked_client
        assert_equal 1 [r client kill id [lindex [regexp -inline {id=(\d+)[^\n]*name=victim} [r client list]] 1]]
        wait_for_blocked_clients_count 0
        r xadd s 3-0 a 3
        # Delete the key and the stream while a client waits on it.
        set rd2 [redis_deferring_client]
        $rd2 xread BLOCK 0 FILTER {.a == 2} STREAMS s $
        wait_for_blocked_client
        r del s
        r set s x
        r xadd other 1-0 a 1
        assert_equal PONG [r ping]
        $rd2 close
        wait_for_blocked_clients_count 0
        $rd close
        assert_equal PONG [r ping]
    }

    test {Many blocked filtered clients with different filters each get their own result} {
        r flushall
        set rds {}
        foreach f {1 2 3} {
            set rd [redis_deferring_client]
            $rd xread BLOCK 0 FILTER ".a == $f" STREAMS s $
            lappend rds $rd
        }
        wait_for_blocked_clients_count 3
        r xadd s 1-0 a 3
        r xadd s 2-0 a 2
        r xadd s 3-0 a 1
        set i 0
        foreach rd $rds {
            incr i
            set res [$rd read]
            set s [lindex [xread_streams $res] 0]
            # Client i (filter .a == i) gets the entry whose id is 4-i.
            assert_equal [list [expr {4 - $i}]-0 [list a $i]] [lindex [dict get $s entries] 0]
            assert_equal caught_up [dict get [fdict $res] status]
            $rd close
        }
        assert_equal 0 [s blocked_clients]
    }

    test {XREAD FILTER: a stream without matches between two matching streams} {
        r flushall
        r xadd a 1-0 v 1
        r xadd b 1-0 v 0
        r xadd c 1-0 v 1
        set res [r xread FILTER {.v == 1} STREAMS a nokey b c a 0 0 0 0 0]
        set keys {}
        set matches {}
        set last {}
        foreach st [xread_streams $res] {
            lappend keys [dict get $st key]
            lappend matches [entry_ids [dict get $st entries]]
            lappend last [dict get $st last_scanned]
        }
        assert_equal {a nokey b c a} $keys
        assert_equal {1-0 {} {} 1-0 1-0} $matches
        assert_equal {1-0 0-0 1-0 1-0 1-0} $last
        assert_equal caught_up [dict get [fdict $res] status]
    } {undefined} {cluster:skip}

    test {Blocked XREAD FILTER rejected at wakeup does not affect later blocking commands} {
        r flushall
        r acl setuser filteruser on nopass +@all ~*
        set rd [redis_deferring_client]
        $rd auth filteruser pass
        assert_equal OK [$rd read]
        $rd xread BLOCK 0 FILTER {.a == 1} STREAMS s $
        wait_for_blocked_clients_count 1
        r acl setuser filteruser -xread
        r xadd s 1-0 a 1
        assert_error {*NOPERM*} {$rd read}
        # The same client now times out in other blocking commands: it must
        # get their own timeout reply.
        $rd blpop nolist 0.05
        assert_equal {} [$rd read]
        r acl setuser filteruser +xread
        $rd xread BLOCK 50 STREAMS s $
        assert_equal {} [$rd read]
        $rd xread BLOCK 50 FILTER {.a == 2} STREAMS s $
        set res [$rd read]
        assert_equal timeout [dict get [fdict $res] status]
        assert_equal 1-0 [dict get [lindex [xread_streams $res] 0] last_scanned]
        $rd close
        r acl deluser filteruser
    }

    test {Blocked XREAD FILTER with $ does not lose entries when the wakeup is postponed} {
        r flushall
        r xadd s 1-0 a 0
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.a == 1} STREAMS s $
        wait_for_blocked_clients_count 1
        # The client is woken up by the XADD while all the clients are
        # paused, so it can execute the command again only later.
        r multi
        r xadd s 2-0 a 1
        r client pause 200 all
        r exec
        set res [$rd read]
        set st [lindex [xread_streams $res] 0]
        assert_equal {2-0} [entry_ids [dict get $st entries]]
        $rd close
    }

    test {Blocked XREAD FILTER keeps its budget and positions when the wakeup is postponed} {
        r flushall
        r xadd s 1-0 a 0
        r xadd s 2-0 a 0
        set rd [redis_deferring_client]
        $rd xread BLOCK 0 FILTER {.a == 1} MAXSCAN 3 STREAMS s 0
        wait_for_blocked_clients_count 1
        # The two entries examined so far are removed: a command starting
        # again from its arguments would have the budget to reach 4-0.
        r multi
        r xtrim s maxlen 0
        r xadd s 3-0 a 0
        r xadd s 4-0 a 1
        r client pause 200 all
        r exec
        set res [$rd read]
        set st [lindex [xread_streams $res] 0]
        assert_equal {} [dict get $st entries]
        assert_equal 3-0 [dict get $st last_scanned]
        assert_equal budget_exhausted [dict get [fdict $res] status]
        $rd close
    }

    test {Blocked XREAD FILTER keeps its timeout when the wakeup is postponed} {
        r flushall
        set rd [redis_deferring_client]
        set start [clock milliseconds]
        $rd xread BLOCK 2000 FILTER {.a == 1} STREAMS s $
        wait_for_blocked_clients_count 1
        r multi
        r xadd s 1-0 a 0
        # A command starting again after the pause with a new timeout would
        # reply after about 3200 milliseconds.
        r client pause 1200 all
        r exec
        set res [$rd read]
        set elapsed [expr {[clock milliseconds] - $start}]
        assert_equal timeout [dict get [fdict $res] status]
        assert_equal 1-0 [dict get [lindex [xread_streams $res] 0] last_scanned]
        assert_range $elapsed 1900 3000
        $rd close
    }

    test {Blocked XREAD FILTER state is released however the command ends} {
        r flushall
        r acl setuser filteruser on nopass +@all ~*
        # One blocked read, woken up three times without a match, then ended
        # in the given way.
        proc filter_blocked_cycle {mode} {
            r del s
            r xadd s 1-0 a 0
            set rd [redis_deferring_client]
            $rd auth filteruser pass
            $rd read
            $rd client id
            set id [$rd read]
            set ms [expr {$mode eq "timeout" ? 150 : 0}]
            # A large expression makes a leaked predicate stand out.
            set values {}
            for {set j 1} {$j <= 300} {incr j} {lappend values $j}
            set expr ".a in \[[join $values {, }]\] and .b == \"some string\""
            $rd xread BLOCK $ms FILTER $expr STREAMS s 0
            wait_for_blocked_clients_count 1
            for {set j 2} {$j <= 4} {incr j} {r xadd s $j-0 a 0}
            switch -- $mode {
                match {
                    r xadd s 5-0 a 2 b "some string"
                    assert_equal caught_up [dict get [fdict [$rd read]] status]
                }
                timeout {
                    assert_equal timeout [dict get [fdict [$rd read]] status]
                }
                unblock-timeout {
                    r client unblock $id timeout
                    assert_equal timeout [dict get [fdict [$rd read]] status]
                }
                unblock-error {
                    r client unblock $id error
                    assert_error {*UNBLOCKED*} {$rd read}
                }
                rejected {
                    r acl setuser filteruser -xread
                    r xadd s 5-0 a 2 b "some string"
                    assert_error {*NOPERM*} {$rd read}
                    r acl setuser filteruser +xread
                }
                postponed {
                    r multi
                    r xadd s 5-0 a 2 b "some string"
                    r client pause 20 all
                    r exec
                    assert_equal caught_up [dict get [fdict [$rd read]] status]
                }
                disconnect {}
            }
            if {$mode ne "disconnect"} {
                # A later command on the same connection starts from scratch.
                $rd xread COUNT 1 FILTER 1 STREAMS s 0
                set st [lindex [xread_streams [$rd read]] 0]
                assert_equal {1-0} [entry_ids [dict get $st entries]]
            }
            $rd close
            wait_for_blocked_clients_count 0
        }
        set modes {match timeout unblock-timeout unblock-error rejected postponed disconnect}
        # Let buffers, stats and the ACL log reach their steady size first.
        for {set j 0} {$j < 3} {incr j} {
            foreach mode $modes {filter_blocked_cycle $mode}
        }
        set before [s used_memory]
        for {set j 0} {$j < 20} {incr j} {
            foreach mode $modes {filter_blocked_cycle $mode}
        }
        wait_for_condition 50 100 {
            [s used_memory] - $before < 65536
        } else {
            fail "Memory grew by [expr {[s used_memory] - $before}] bytes"
        }
        r acl deluser filteruser
    }

    test {FILTER and MAXSCAN can't be given more than once} {
        r flushall
        r xadd s 1-0 a 1
        assert_error {*syntax error*} {r xrange s - + FILTER 1 FILTER 0}
        assert_error {*syntax error*} {r xrevrange s + - FILTER 1 FILTER 0}
        assert_error {*syntax error*} {r xrange s - + FILTER 1 MAXSCAN 1 MAXSCAN 2}
        assert_error {*syntax error*} {r xread FILTER 1 FILTER 0 STREAMS s 0}
        assert_error {*syntax error*} {r xread FILTER 1 MAXSCAN 1 MAXSCAN 2 STREAMS s 0}
        assert_error {*syntax error*} {r xread MAXSCAN 1 MAXSCAN 2 FILTER 1 STREAMS s 0}
    }

    test {XREAD FILTER reports an invalid expression before IDs and key types} {
        r flushall
        r set str x
        assert_error {*syntax error in FILTER expression*} {r xread FILTER {.a ==} STREAMS s notanid}
        assert_error {*syntax error in FILTER expression*} {r xread FILTER {.a ==} STREAMS str 0}
        assert_error {*syntax error in FILTER expression*} {r xread FILTER {.a ==} STREAMS str $}
        assert_error {*NUL*} {r xread FILTER "1\x00" STREAMS s notanid}
        # With a valid expression the other errors are still reported.
        assert_error {*Invalid stream ID*} {r xread FILTER 1 STREAMS s notanid}
        assert_error {*WRONGTYPE*} {r xread FILTER 1 STREAMS str 0}
    }

    test {FILTER numeric conversion needs the whole value to be a number} {
        r flushall
        r xadd s 1-0 v "5\x00junk"
        r xadd s 2-0 v 5
        set d [fdict [r xrange s - + FILTER {.v == 5}]]
        assert_equal {2-0} [entry_ids [dict get $d entries]]
        # A value that is not a number converts to zero.
        set d [fdict [r xrange s - + FILTER {.v == 0}]]
        assert_equal {1-0} [entry_ids [dict get $d entries]]
    }

    test {XREAD FILTER and MAXSCAN: key extraction} {
        assert_equal {a b} [r command getkeys xread FILTER {.a == 1} MAXSCAN 5 STREAMS a b 0 0]
        assert_equal {a b} [r command getkeys xread COUNT 1 MAXSCAN 5 FILTER {.a == 1} BLOCK 0 STREAMS a b 0 0]
        # The expression is an option argument, whatever its content.
        assert_equal {a} [r command getkeys xread FILTER streams STREAMS a 0]
        assert_equal {a} [r command getkeys xrange a - + FILTER {.a == 1} MAXSCAN 5]
    }

    test {XREAD FILTER honors key permissions} {
        r flushall
        r xadd a1 1-0 v 1
        r xadd b1 1-0 v 1
        r acl setuser keyuser on nopass +@all ~a*
        set rd [redis_deferring_client]
        $rd auth keyuser pass
        assert_equal OK [$rd read]
        $rd xread FILTER {.v == 1} STREAMS a1 0
        set res [$rd read]
        assert_equal {1-0} [entry_ids [dict get [lindex [xread_streams $res] 0] entries]]
        $rd xread FILTER {.v == 1} STREAMS a1 b1 0 0
        assert_error {*NOPERM*} {$rd read}
        $rd close
        r acl deluser keyuser
    }
}
