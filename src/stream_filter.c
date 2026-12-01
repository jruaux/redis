/*
 * Copyright (c) 2026-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/* Server side filtering of stream reads: the FILTER and MAXSCAN options of
 * XRANGE, XREVRANGE and XREAD.
 *
 * Everything here runs only when FILTER is given: reads without it keep using
 * streamReplyWithRange() and never reach this file.
 *
 * The predicate is written in the expression language shared with vector
 * sets (see expr.c). Selectors are resolved against the field-value
 * pairs of the entry under examination, and values are always strings. */

#include "server.h"
#include "stream.h"
#include "expr.h"

#define STREAM_FILTER_DEFAULT_MAXSCAN 1000

static exprstate *streamFilterCompileOrReply(client *c, robj *expr);

/* Check that the FILTER expression in 'filter' is valid. On error C_ERR is
 * returned after replying to the client. */
int streamFilterCheckOrReply(client *c, robj *filter) {
    exprstate *es = streamFilterCompileOrReply(c,filter);
    if (es == NULL) return C_ERR;
    exprFree(es);
    return C_OK;
}

/* What stopped the search of the next matching entry. */
#define SF_MATCH 0  /* An entry matched: its fields are ready to be emitted. */
#define SF_END 1    /* No more entries in the requested range. */
#define SF_BUDGET 2 /* No scan budget left. */

/* Compile the FILTER expression in 'expr'. On error NULL is returned after
 * replying to the client. */
static exprstate *streamFilterCompileOrReply(client *c, robj *expr) {
    char *str = expr->ptr;
    size_t len = sdslen(str);

    /* The compiler handles the expression as a C string: instead of silently
     * compiling just what comes before a NUL byte, refuse it. */
    if (memchr(str,'\0',len) != NULL) {
        addReplyError(c,"FILTER expression must not contain NUL bytes");
        return NULL;
    }

    int errpos = 0;
    exprstate *es = exprCompile(str,&errpos);
    if (es == NULL) {
        if (errpos < 0 || (size_t)errpos >= len) errpos = 0;
        addReplyErrorFormat(c,"syntax error in FILTER expression near: %s",
                            str+errpos);
    }
    return es;
}

/* ----------------------------------------------------------------------
 * Scan of a stream for matching entries
 * ---------------------------------------------------------------------- */

/* A scan in progress over a range of a stream. */
typedef struct streamFilterScan {
    streamIterator si;
    exprstate *expr;
    long long *budget;   /* Entries that can still be examined. It is shared
                          * by all the scans of a command. */
    streamID *last;      /* Set to the ID of every entry examined. */
    /* The entry under examination. */
    int64_t numfields;
    unsigned char *lp_ele;            /* Iterator position at its first field. */
    unsigned char *master_fields_ptr;
} streamFilterScan;

static void streamFilterScanStart(streamFilterScan *scan, stream *s,
                                  streamID *start, streamID *end, int rev,
                                  exprstate *expr, long long *budget,
                                  streamID *last)
{
    streamIteratorStart(&scan->si,s,start,end,rev);
    /* Deleted entries retained in the listpacks cost a visit as any other
     * entry, so they are counted against the budget instead of being skipped
     * inside the iterator. */
    scan->si.skip_tombstones = 0;
    scan->expr = expr;
    scan->budget = budget;
    scan->last = last;
}

static void streamFilterScanStop(streamFilterScan *scan) {
    streamIteratorStop(&scan->si);
}

/* Put the iterator back at the first field of the current entry. */
static inline void streamFilterScanRewindEntry(streamFilterScan *scan) {
    scan->si.lp_ele = scan->lp_ele;
    scan->si.master_fields_ptr = scan->master_fields_ptr;
}

/* Move the iterator past the fields of the current entry, as the iterator
 * requires before asking for the next ID. */
static void streamFilterScanSkipEntry(streamFilterScan *scan) {
    streamIterator *si = &scan->si;
    int64_t to_skip = (si->entry_flags & STREAM_ITEM_FLAG_SAMEFIELDS) ?
                      scan->numfields : scan->numfields*2;
    si->lp_ele = scan->lp_ele;
    while (to_skip--) si->lp_ele = lpNext(si->lp,si->lp_ele);
}

/* Selector resolver: return the value of the first field of the current entry
 * having the specified name, as a string token. */
static exprtoken *streamFilterSelector(void *privdata, const char *name,
                                       size_t name_len)
{
    streamFilterScan *scan = privdata;
    streamIterator *si = &scan->si;

    streamFilterScanRewindEntry(scan);
    for (int64_t j = 0; j < scan->numfields; j++) {
        unsigned char *field, *value;
        int64_t field_len, value_len;
        streamIteratorGetField(si,&field,&value,&field_len,&value_len);
        if ((size_t)field_len != name_len || memcmp(field,name,name_len) != 0)
            continue;

        exprtoken *t = exprNewToken(EXPR_TOKEN_STR);
        t->str.len = value_len;
        if (value == si->value_buf) {
            /* Integer encoded value: its string form lives in the iterator
             * buffer, which the next lookup overwrites. */
            t->str.heapstr = zmalloc(value_len+1);
            memcpy(t->str.heapstr,value,value_len);
            t->str.start = t->str.heapstr;
        } else {
            /* Reference the listpack: nothing modifies the stream while the
             * expression runs. */
            t->str.start = (char*)value;
        }
        return t;
    }
    return NULL;
}

/* Search the next matching entry, examining at most the entries the budget
 * allows. On SF_MATCH the ID is stored in 'id' and the caller must emit the
 * entry with streamFilterScanEmitEntry() before calling again.
 *
 * The budget is checked before moving the iterator, so that we never look at
 * an entry we can't pay for: when the budget ends exactly at the end of the
 * range, SF_BUDGET is returned. */
static int streamFilterScanNext(streamFilterScan *scan, streamID *id) {
    streamIterator *si = &scan->si;

    while (1) {
        if (*scan->budget == 0) return SF_BUDGET;
        if (!streamIteratorGetID(si,id,&scan->numfields)) return SF_END;
        (*scan->budget)--;
        *scan->last = *id;
        scan->lp_ele = si->lp_ele;
        scan->master_fields_ptr = si->master_fields_ptr;

        if (!(si->entry_flags & STREAM_ITEM_FLAG_DELETED) &&
            exprRun(scan->expr,streamFilterSelector,scan))
        {
            streamFilterScanRewindEntry(scan);
            return SF_MATCH;
        }
        streamFilterScanSkipEntry(scan);
    }
}

static void addReplyStreamID(client *c, streamID *id) {
    char buf[64];
    int len = snprintf(buf,sizeof(buf),"%llu-%llu",
                       (unsigned long long)id->ms,(unsigned long long)id->seq);
    addReplyBulkCBuffer(c,buf,len);
}

/* Emit the entry streamFilterScanNext() stopped at, in the same format of
 * unfiltered reads: all the fields, in their order. */
static void streamFilterScanEmitEntry(client *c, streamFilterScan *scan,
                                      streamID *id)
{
    addReplyArrayLen(c,2);
    addReplyStreamID(c,id);
    addReplyArrayLen(c,scan->numfields*2);
    for (int64_t j = 0; j < scan->numfields; j++) {
        unsigned char *field, *value;
        int64_t field_len, value_len;
        streamIteratorGetField(&scan->si,&field,&value,&field_len,&value_len);
        addReplyBulkCBuffer(c,field,field_len);
        addReplyBulkCBuffer(c,value,value_len);
    }
}

/* ----------------------------------------------------------------------
 * XRANGE / XREVRANGE
 * ---------------------------------------------------------------------- */

/* XRANGE and XREVRANGE with the FILTER or MAXSCAN option: the caller found
 * one of them among the options, that are all parsed again here. 'start' and
 * 'end' are the inclusive bounds of the range.
 *
 * The reply is a map:
 *
 *   entries: the matching entries, in the order of the scan.
 *   last_scanned: ID of the last entry examined, or null if none was.
 *   status: exhausted | count_reached | budget_exhausted
 */
void xrangeFilteredCommand(client *c, int rev, streamID *start, streamID *end) {
    long long count = -1;   /* -1 means, no COUNT argument given. */
    long long maxscan = 0;  /* 0 means, no MAXSCAN argument given. */
    robj *filter = NULL;

    for (int j = 4; j < c->argc; j++) {
        char *o = c->argv[j]->ptr;
        int additional = c->argc-j-1;
        if (strcasecmp(o,"COUNT") == 0 && additional >= 1) {
            if (getLongLongFromObjectOrReply(c,c->argv[j+1],&count,NULL)
                != C_OK) return;
            if (count < 0) count = 0;
            j++; /* Consume additional arg. */
        } else if (strcasecmp(o,"FILTER") == 0 && additional >= 1 &&
                   filter == NULL)
        {
            filter = c->argv[j+1];
            j++; /* Consume additional arg. */
        } else if (strcasecmp(o,"MAXSCAN") == 0 && additional >= 1 &&
                   maxscan == 0)
        {
            if (getLongLongFromObjectOrReply(c,c->argv[j+1],&maxscan,NULL)
                != C_OK) return;
            if (maxscan <= 0) {
                addReplyError(c,"MAXSCAN must be a positive integer");
                return;
            }
            j++; /* Consume additional arg. */
        } else {
            addReplyErrorObject(c,shared.syntaxerr);
            return;
        }
    }
    if (filter == NULL) {
        addReplyError(c,"MAXSCAN requires the FILTER option");
        return;
    }

    exprstate *expr = streamFilterCompileOrReply(c,filter);
    if (expr == NULL) return;

    kvobj *kv = lookupKeyRead(c->db,c->argv[1]);
    if (checkType(c,kv,OBJ_STREAM)) {
        exprFree(expr);
        return;
    }

    long long budget = maxscan ? maxscan : STREAM_FILTER_DEFAULT_MAXSCAN;
    streamID last = {0,0};
    int status = SF_END;
    int count_reached = (count == 0);
    size_t emitted = 0;

    addReplyMapLen(c,3);
    addReplyBulkCString(c,"entries");
    void *arraylen_ptr = addReplyDeferredLen(c);
    if (kv != NULL && !count_reached) {
        streamFilterScan scan;
        streamID id;
        streamFilterScanStart(&scan,kv->ptr,start,end,rev,expr,&budget,&last);
        while ((status = streamFilterScanNext(&scan,&id)) == SF_MATCH) {
            streamFilterScanEmitEntry(c,&scan,&id);
            emitted++;
            if (count > 0 && emitted == (size_t)count) {
                count_reached = 1;
                break;
            }
        }
        streamFilterScanStop(&scan);
    }
    setDeferredArrayLen(c,arraylen_ptr,emitted);

    /* The budget only decreases when an entry is examined. */
    int scanned = budget != (maxscan ? maxscan : STREAM_FILTER_DEFAULT_MAXSCAN);
    addReplyBulkCString(c,"last_scanned");
    if (scanned) addReplyStreamID(c,&last);
    else addReplyNull(c);

    /* An exhausted budget wins over a result limit reached with the same
     * entry: we did not look further, so we can't promise anything more. */
    addReplyBulkCString(c,"status");
    if (budget == 0) addReplyBulkCString(c,"budget_exhausted");
    else if (count_reached) addReplyBulkCString(c,"count_reached");
    else addReplyBulkCString(c,"exhausted");

    exprFree(expr);
}

/* ----------------------------------------------------------------------
 * XREAD
 * ---------------------------------------------------------------------- */

/* State of an XREAD with the FILTER option. It is owned by the command while
 * it runs, and by the client (c->bstate.stream_filter) while it is blocked,
 * so that every wakeup continues from where the previous execution stopped
 * instead of starting from the arguments again.
 *
 * A blocked client keeps CLIENT_EXECUTING_COMMAND set until its command is
 * done, so the state is released by resetClient() if the command is dropped
 * without being executed again (timeout, CLIENT UNBLOCK, a wakeup rejected
 * before reaching the command, ...), and by freeClient(). */
typedef struct streamFilterRead {
    exprstate *expr;        /* Compiled predicate. */
    long long budget;       /* Entries that can still be examined. */
    long long count;        /* COUNT: max matches per stream, 0 if none. */
    long long maxcount;     /* MAXCOUNT: max matches in total, 0 if none. */
    long long maxsize;      /* MAXSIZE: reply bytes threshold, 0 if none. */
    uint64_t timeout;       /* BLOCK: absolute deadline, 0 to wait forever. */
    int has_block;          /* True if BLOCK was given. */
    int streams_arg;        /* Index of the first key in argv. */
    int streams_count;
    streamID ids[];         /* For each stream, the last ID examined: the
                             * next scan starts after it. */
} streamFilterRead;

static void streamFilterReadFree(streamFilterRead *fr) {
    exprFree(fr->expr);
    zfree(fr);
}

/* Release the state of a blocked XREAD with the FILTER option, if any. To
 * call when the blocked command is not going to be executed again. */
void streamFilterReleaseBlockedState(client *c) {
    if (c->bstate.stream_filter == NULL) return;
    streamFilterReadFree(c->bstate.stream_filter);
    c->bstate.stream_filter = NULL;
}

static void xreadFilteredReplyHeader(client *c, streamFilterRead *fr) {
    addReplyMapLen(c,2);
    addReplyBulkCString(c,"streams");
    addReplyArrayLen(c,fr->streams_count);
}

/* Emit the result of a stream without matches. */
static void xreadFilteredReplyEmptyStream(client *c, streamFilterRead *fr, int j) {
    addReplyMapLen(c,3);
    addReplyBulkCString(c,"key");
    addReplyBulk(c,c->argv[fr->streams_arg+j]);
    addReplyBulkCString(c,"entries");
    addReplyArrayLen(c,0);
    addReplyBulkCString(c,"last_scanned");
    addReplyStreamID(c,fr->ids+j);
}

/* Emit the results of the streams from 'from' on, all without matches, and
 * the status ending the reply. */
static void xreadFilteredReplyTail(client *c, streamFilterRead *fr, int from,
                                   const char *status)
{
    for (int j = from; j < fr->streams_count; j++)
        xreadFilteredReplyEmptyStream(c,fr,j);
    addReplyBulkCString(c,"status");
    addReplyBulkCString(c,status);
}

/* Serve an XREAD with the FILTER option, either replying to the client or
 * blocking it. The function takes the ownership of 'fr'.
 *
 * All the keys must have been checked to be streams or missing: once the
 * reply is started there is no way to turn it into an error.
 *
 * The reply is a map:
 *
 *   streams: array with a map for every requested stream, in the order of the
 *            arguments, each with:
 *       key: the key name.
 *       entries: the matching entries.
 *       last_scanned: ID of the last entry examined, or the ID the scan had
 *                     to start after if no entry was examined.
 *   status: caught_up | result_limit | budget_exhausted | timeout
 *
 * A client that has to block must not receive anything before, so the reply
 * is started only when the first match is found: the streams scanned before
 * had no matches and are emitted at that point. */
static void xreadFilteredServe(client *c, streamFilterRead *fr) {
    int replied = 0;        /* Streams emitted so far, if the reply started. */
    int started = 0;        /* True if the reply was started. */
    int limited = 0;        /* True if a result limit stopped a scan. */
    size_t total = 0;       /* Matches emitted so far across all streams. */
    /* MAXSIZE is checked against the output bytes of the command, that are
     * not zero at this point inside MULTI/EXEC. */
    long long maxsize = fr->maxsize ?
                        fr->maxsize + (long long)c->net_output_bytes_curr_cmd : 0;

    for (int i = 0; i < fr->streams_count && fr->budget > 0; i++) {
        /* A cumulative limit already reached leaves the next streams
         * unvisited. */
        if ((fr->maxcount && total >= (size_t)fr->maxcount) ||
            (maxsize && total > 0 &&
             c->net_output_bytes_curr_cmd >= (size_t)maxsize))
        {
            limited = 1;
            break;
        }

        kvobj *o = lookupKeyRead(c->db,c->argv[fr->streams_arg+i]);
        streamID start = fr->ids[i];
        /* We want the entries greater than the last ID examined. */
        if (o != NULL && streamIncrID(&start) == C_OK) {
            /* COUNT is per stream, MAXCOUNT is across all of them. */
            size_t limit = fr->count;
            if (fr->maxcount) {
                size_t remaining = (size_t)fr->maxcount - total;
                if (limit == 0 || remaining < limit) limit = remaining;
            }

            streamFilterScan scan;
            streamID id;
            size_t emitted = 0;
            void *arraylen_ptr = NULL;
            streamFilterScanStart(&scan,o->ptr,&start,NULL,0,fr->expr,
                                  &fr->budget,fr->ids+i);
            while (1) {
                if ((limit && emitted == limit) ||
                    (maxsize && total+emitted > 0 &&
                     c->net_output_bytes_curr_cmd >= (size_t)maxsize))
                {
                    limited = 1;
                    break;
                }
                if (streamFilterScanNext(&scan,&id) != SF_MATCH) break;
                if (!started) {
                    xreadFilteredReplyHeader(c,fr);
                    started = 1;
                }
                if (emitted == 0) {
                    /* The streams before this one that were not emitted
                     * had no matches. */
                    for (; replied < i; replied++)
                        xreadFilteredReplyEmptyStream(c,fr,replied);
                    addReplyMapLen(c,3);
                    addReplyBulkCString(c,"key");
                    addReplyBulk(c,c->argv[fr->streams_arg+i]);
                    addReplyBulkCString(c,"entries");
                    arraylen_ptr = addReplyDeferredLen(c);
                }
                streamFilterScanEmitEntry(c,&scan,&id);
                emitted++;
            }
            streamFilterScanStop(&scan);
            if (emitted) {
                setDeferredArrayLen(c,arraylen_ptr,emitted);
                addReplyBulkCString(c,"last_scanned");
                addReplyStreamID(c,fr->ids+i);
                replied++;
                total += emitted;
            }
        }
    }

    if (!started) {
        /* Nothing matched. If we can wait for new entries, and we are still
         * allowed to examine them, block: the state stays with the client. */
        if (fr->has_block && fr->budget > 0 &&
            !(c->flags & CLIENT_DENY_BLOCKING))
        {
            /* The deadline is the one of the first execution, also when the
             * wakeup could not execute the command right away (for instance
             * because clients were paused) and it is not flagged as executed
             * again: blockForKeys() would not preserve it in that case. */
            c->bstate.stream_filter = fr;
            blockForKeys(c,BLOCKED_STREAM,c->argv+fr->streams_arg,
                         fr->streams_count,fr->timeout,0);
            return;
        }
        xreadFilteredReplyHeader(c,fr);
    }

    /* An exhausted budget wins over a result limit reached with the same
     * entry: we did not look further, so we can't promise anything more. */
    const char *status = "caught_up";
    if (fr->budget == 0) status = "budget_exhausted";
    else if (limited) status = "result_limit";
    xreadFilteredReplyTail(c,fr,replied,status);
    streamFilterReadFree(fr);
}

/* First execution of an XREAD with the FILTER option: 'ids' are the IDs
 * given for each stream, with the special ones already resolved, and the
 * keys were checked to be streams or missing. 'maxscan' is 0 if MAXSCAN
 * was not given. */
void xreadFilteredCommand(client *c, robj *filter, long long maxscan,
                          long long count, long long maxcount,
                          long long maxsize, int streams_arg,
                          int streams_count, streamID *ids, int has_block,
                          uint64_t timeout)
{
    exprstate *expr = streamFilterCompileOrReply(c,filter);
    if (expr == NULL) return;

    streamFilterRead *fr = zmalloc(sizeof(*fr)+sizeof(streamID)*streams_count);
    fr->expr = expr;
    fr->budget = maxscan ? maxscan : STREAM_FILTER_DEFAULT_MAXSCAN;
    fr->count = count;
    fr->maxcount = maxcount;
    fr->maxsize = maxsize;
    fr->timeout = timeout;
    fr->has_block = has_block;
    fr->streams_arg = streams_arg;
    fr->streams_count = streams_count;
    memcpy(fr->ids,ids,sizeof(streamID)*streams_count);
    xreadFilteredServe(c,fr);
}

/* If the client is executing again, after a wakeup, the XREAD with the FILTER
 * option it was blocked for, continue it from the saved state and return 1.
 * Otherwise return 0: the command has to be executed from its arguments.
 *
 * The state can only belong to the command being executed: it is released
 * as soon as a blocked command is dropped (see streamFilterRead). */
int xreadFilteredResume(client *c) {
    streamFilterRead *fr = c->bstate.stream_filter;
    if (fr == NULL) return 0;
    c->bstate.stream_filter = NULL;

    /* The keys may have changed type while the client was blocked. */
    for (int j = 0; j < fr->streams_count; j++) {
        kvobj *o = lookupKeyReadWithFlags(c->db,c->argv[fr->streams_arg+j],
                                          LOOKUP_NOSTATS|LOOKUP_NOTOUCH);
        if (checkType(c,o,OBJ_STREAM)) {
            streamFilterReadFree(fr);
            return 1;
        }
    }

    xreadFilteredServe(c,fr);
    return 1;
}

/* Reply to a client blocked in XREAD with the FILTER option when it times
 * out: the positions reached by the wakeups that found no match are not
 * lost. */
void xreadFilteredReplyTimeout(client *c) {
    streamFilterRead *fr = c->bstate.stream_filter;
    xreadFilteredReplyHeader(c,fr);
    xreadFilteredReplyTail(c,fr,0,"timeout");
    streamFilterReleaseBlockedState(c);
}
