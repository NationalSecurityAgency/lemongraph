#ifndef LG_SPLICE_H
#define LG_SPLICE_H

/*
 * Not installed: the regions of a splice-kind property record (core/splice.c). A splice turns its parent's value into the
 * new one by replacing byte ranges of it. The record holds the regions back to back to its end, each `gap len plen` (uic
 * varints) then the plen payload bytes: gap is how far the region starts past the end of the one before (past the start
 * of the value, for the first), len how many bytes of the parent it replaces, and the payload what replaces them. Every
 * region changes something (len or plen is nonzero) and every one after the first has a gap, so regions are in order,
 * apart, and a list has one encoding. No region touches the parent's last byte (the document end).
 */

#include <stddef.h>
#include <stdint.h>

typedef struct { uint64_t gap, len; const uint8_t *pay; size_t plen; } lg_splice_region_t;

/* The region at *p (before end), advancing *p past it: 1, 0 at end, -1 when the bytes are not one. */
int lg_splice_next(const uint8_t **p, const uint8_t *end, lg_splice_region_t *r);

/* Checks a list of regions (rn bytes at regs) against a parent of pn bytes: 0 with the new value's length, the payload
 * bytes and the region count (each optional); -1 when it is malformed, empty, or reaches the parent's last byte. */
int lg_splice_check(const uint8_t *regs, size_t rn, size_t pn, size_t *vn, size_t *pay, size_t *count);

/* Writes the value a checked list makes of parent p (pn bytes) at out, which holds the length lg_splice_check gave. */
void lg_splice_apply(const uint8_t *regs, size_t rn, const uint8_t *p, size_t pn, uint8_t *out);

/* An edit lg_splice_diff found: a's bytes [off, off + len) become b's [boff, boff + plen). */
typedef struct { size_t off, len, boff, plen; } lg_splice_edit_t;

/* The edits that turn stored container a into stored container b (an, bn bytes, both without the document end), at most
 * max: in order, apart, on element boundaries. Arrays are walked as the sorted sets they are, objects member by member
 * in their stored order (the order members were first written in: a merge appends new ones), descending into a member whose value changed. The edits are exact whatever the input, only larger when it
 * is not stored as described. 0 and *n (0 when a and b are equal); -1 when more than max would be needed. */
int lg_splice_diff(const uint8_t *a, size_t an, const uint8_t *b, size_t bn, lg_splice_edit_t *e, size_t max, size_t *n);

/* The bytes lg_splice_put writes for n edits, and the encoding itself (payload from b, as lg_splice_diff gave them):
 * returns the bytes written. */
size_t lg_splice_size(const lg_splice_edit_t *e, size_t n);
size_t lg_splice_put(uint8_t *out, const lg_splice_edit_t *e, size_t n, const uint8_t *b);

/* One region's header (gap, len, plen) at out, at most 3 * 9 bytes; returns the bytes written. The payload follows it. */
size_t lg_splice_put_head(uint8_t *out, uint64_t gap, uint64_t len, uint64_t plen);

#endif
