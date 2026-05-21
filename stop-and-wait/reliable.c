#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <stdlib.h>
#include <stddef.h>
#include <assert.h>
#include <poll.h>
#include <errno.h>
#include <time.h>
#include <sys/time.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <netinet/in.h>

#include "rlib.h"

struct reliable_state
{
  rel_t *next; /* Linked list for traversing all connections */
  rel_t **prev;

  conn_t *c; /* This is the connection object */

  /* Add your own data fields below this */

  uint32_t next_seqno;   /* next seqno to send */
  uint32_t expect_seqno; /* next seqno expected from peer */

  int timeout_ms; /* retransmission timeout */

  int has_unacked;        /* one outstanding packet in Lab 1 */
  packet_t unacked_pkt;   /* saved packet for retransmission */
  size_t unacked_len;     /* actual bytes in saved packet */
  uint32_t unacked_seqno; /* seqno of saved packet */
  long long sent_at_ms;   /* send time of saved packet */

  int has_pending_recv; /* packet waiting for output space */
  packet_t pending_pkt; /* saved incoming packet */
  size_t pending_len;   /* actual bytes in saved incoming packet */
  size_t pending_off;   /* bytes already written to output */

  int local_eof;       /* input side ended */
  int remote_eof;      /* received EOF packet */
  int output_eof_done; /* delivered EOF to output */
};
rel_t *rel_list;

/* current time in ms */
static long long now_ms(void)
{
  struct timeval tv;
  gettimeofday(&tv, NULL);
  return (long long)tv.tv_sec * 1000LL + tv.tv_usec / 1000LL;
}

/* validate checksum/length */
static int valid_packet(packet_t *pkt, size_t n, size_t *real_len)
{
  uint16_t len;
  uint16_t old_cksum, new_cksum;
  packet_t temp;

  if (n < 8)
    return 0;

  len = ntohs(pkt->len);

  if (len == 8)
  {
    /* ack-only packet */
  }
  else
  {
    /* checksum (2) + length (2) + ackno (4) + seqno (4) */
    if (len < 12 || len > 512)
      return 0;

    /* packet is truncated */
    if (n < len)
      return 0;
  }

  memset(&temp, 0, sizeof(temp));
  memcpy(&temp, pkt, len);

  old_cksum = temp.cksum;
  temp.cksum = 0;
  new_cksum = cksum(&temp, len);

  if (old_cksum != new_cksum)
    return 0;

  if (real_len)
    *real_len = len;

  return 1;
}

/* make ack packet */
static size_t make_ack(rel_t *r, packet_t *pkt)
{
  memset(pkt, 0, sizeof(*pkt));
  pkt->len = htons(8);
  pkt->ackno = htonl(r->expect_seqno);
  pkt->cksum = 0;
  pkt->cksum = cksum(pkt, 8);
  return 8;
}

/* make data packet */
static size_t make_data(rel_t *r, packet_t *pkt, const char *buf, size_t data_len, uint32_t seqno)
{
  size_t len = 12 + data_len;

  memset(pkt, 0, sizeof(*pkt));
  pkt->len = htons((uint16_t)len);
  pkt->ackno = htonl(r->expect_seqno);
  pkt->seqno = htonl(seqno);

  if (data_len > 0)
    memcpy(pkt->data, buf, data_len);

  pkt->cksum = 0;
  pkt->cksum = cksum(pkt, len);
  return len;
}

/* send current cumulative ack */
static void send_ack(rel_t *r)
{
  packet_t ack;
  size_t len = make_ack(r, &ack);
  conn_sendpkt(r->c, &ack, len);
}

/* destroy only when everything is finished */
static void maybe_destroy(rel_t *r)
{
  if (r->local_eof && r->remote_eof && r->output_eof_done &&
      !r->has_unacked && !r->has_pending_recv)
    rel_destroy(r);
}

/* process incoming cumulative ack */
static void handle_ack(rel_t *r, uint32_t ackno)
{
  if (r->has_unacked && ackno == r->unacked_seqno + 1)
  {
    r->has_unacked = 0;
    rel_read(r);
    maybe_destroy(r);
  }
}

/* continue pending output if buffer frees up */
static void flush_pending(rel_t *r)
{
  uint16_t len;
  uint32_t seqno;
  size_t data_len, left;
  int wrote;

  if (!r->has_pending_recv)
    return;

  len = ntohs(r->pending_pkt.len);
  seqno = ntohl(r->pending_pkt.seqno);
  data_len = len - 12;

  if (seqno != r->expect_seqno)
    return;

  if (data_len == 0)
  {
    conn_output(r->c, NULL, 0);
    r->remote_eof = 1;
    r->output_eof_done = 1;
    r->expect_seqno++;
    r->has_pending_recv = 0;
    r->pending_off = 0;
    send_ack(r);
    maybe_destroy(r);
    return;
  }

  left = data_len - r->pending_off;
  if (left == 0)
  {
    r->expect_seqno++;
    r->has_pending_recv = 0;
    r->pending_off = 0;
    send_ack(r);
    maybe_destroy(r);
    return;
  }

  if (conn_bufspace(r->c) <= 0)
    return;

  wrote = conn_output(r->c, r->pending_pkt.data + r->pending_off, left);
  if (wrote > 0)
    r->pending_off += wrote;

  if (r->pending_off == data_len)
  {
    r->expect_seqno++;
    r->has_pending_recv = 0;
    r->pending_off = 0;
    send_ack(r);
    maybe_destroy(r);
  }
}

/* Creates a new reliable protocol session, returns NULL on failure.
 * Exactly one of c and ss should be NULL.  (ss is NULL when called
 * from rlib.c, while c is NULL when this function is called from
 * rel_demux.) */
rel_t *rel_create(conn_t *c, const struct sockaddr_storage *ss,
                  const struct config_common *cc)
{
  rel_t *r;

  r = xmalloc(sizeof(*r));
  memset(r, 0, sizeof(*r));

  if (!c)
  {
    c = conn_create(r, ss);
    if (!c)
    {
      free(r);
      return NULL;
    }
  }

  r->c = c;
  r->next = rel_list;
  r->prev = &rel_list;
  if (rel_list)
    rel_list->prev = &r->next;
  rel_list = r;

  /* Do any other initialization you need here */
  r->next_seqno = 1;
  r->expect_seqno = 1;
  r->timeout_ms = cc->timeout;

  return r;
}

void rel_destroy(rel_t *r)
{
  if (r->next)
    r->next->prev = r->prev;
  *r->prev = r->next;
  conn_destroy(r->c);

  /* Free any other allocated memory here */
  free(r);
}

/* This function only gets called when the process is running as a
 * server and must handle connections from multiple clients.  You have
 * to look up the rel_t structure based on the address in the
 * sockaddr_storage passed in.  If this is a new connection (sequence
 * number 1), you will need to allocate a new conn_t using rel_create
 * ().  (Pass rel_create NULL for the conn_t, so it will know to
 * allocate a new connection.)
 */
void rel_demux(const struct config_common *cc,
               const struct sockaddr_storage *ss,
               packet_t *pkt, size_t len)
{
  /* Lab 1: not needed */
}

void rel_recvpkt(rel_t *r, packet_t *pkt, size_t n)
{
  size_t len;
  uint16_t pktlen;
  uint32_t ackno, seqno;
  size_t data_len;
  int wrote;

  if (!valid_packet(pkt, n, &len))
    return;

  pktlen = ntohs(pkt->len);
  ackno = ntohl(pkt->ackno);

  /* data packets can also carry piggybacked acks */
  handle_ack(r, ackno);

  if (pktlen == 8)
    return;

  seqno = ntohl(pkt->seqno);
  data_len = pktlen - 12;

  /* duplicate old packet */
  if (seqno < r->expect_seqno)
  {
    send_ack(r);
    return;
  }

  /* future out-of-order packet: in Lab 1 just ack current expectation */
  if (seqno > r->expect_seqno)
  {
    send_ack(r);
    return;
  }

  /* if same packet is already pending for output, wait */
  if (r->has_pending_recv)
    return;

  /* EOF packet */
  if (data_len == 0)
  {
    conn_output(r->c, NULL, 0);
    r->remote_eof = 1;
    r->output_eof_done = 1;
    r->expect_seqno++;
    send_ack(r);
    maybe_destroy(r);
    return;
  }

  /* no space right now: save and wait for rel_output */
  if (conn_bufspace(r->c) <= 0)
  {
    r->has_pending_recv = 1;
    memcpy(&r->pending_pkt, pkt, pktlen);
    r->pending_len = pktlen;
    r->pending_off = 0;
    return;
  }

  wrote = conn_output(r->c, pkt->data, data_len);

  if (wrote < 0)
    return;

  if ((size_t)wrote < data_len)
  {
    r->has_pending_recv = 1;
    memcpy(&r->pending_pkt, pkt, pktlen);
    r->pending_len = pktlen;
    r->pending_off = wrote;
    return;
  }

  r->expect_seqno++;
  send_ack(r);
  maybe_destroy(r);
}

void rel_read(rel_t *s)
{
  char buf[500];
  int n;
  size_t pktlen;

  if (s->has_unacked)
    return;

  if (s->local_eof)
    return;

  n = conn_input(s->c, buf, sizeof(buf));

  if (n == 0)
    return;

  if (n < 0)
  {
    /* send EOF as zero-length data packet */
    s->local_eof = 1;
    pktlen = make_data(s, &s->unacked_pkt, NULL, 0, s->next_seqno);
  }
  else
  {
    pktlen = make_data(s, &s->unacked_pkt, buf, n, s->next_seqno);
  }

  s->has_unacked = 1;
  s->unacked_len = pktlen;
  s->unacked_seqno = s->next_seqno;
  s->sent_at_ms = now_ms();
  s->next_seqno++;

  conn_sendpkt(s->c, &s->unacked_pkt, s->unacked_len);
}

void rel_output(rel_t *r)
{
  flush_pending(r);
  maybe_destroy(r);
}

void rel_timer()
{
  /* Retransmit any packets that need to be retransmitted */
  rel_t *r;
  long long cur;

  for (r = rel_list; r; r = r->next)
  {
    if (!r->has_unacked)
      continue;

    cur = now_ms();
    if (cur - r->sent_at_ms >= r->timeout_ms)
    {
      conn_sendpkt(r->c, &r->unacked_pkt, r->unacked_len);
      r->sent_at_ms = cur;
    }
  }
}