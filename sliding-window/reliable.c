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

typedef struct
{
  int used;
  uint32_t seqno;
  packet_t pkt;
  size_t len;
  long long sent_at_ms;
} send_slot_t;

typedef struct
{
  int used;
  uint32_t seqno;
  packet_t pkt;
  size_t len;
  size_t off;
} recv_slot_t;

struct reliable_state
{
  rel_t *next; /* Linked list for traversing all connections */
  rel_t **prev;

  conn_t *c; /* This is the connection object */

  /* Add your own data fields below this */

  int window;     /* sender/receiver window size */
  int timeout_ms; /* retransmission timeout */

  uint32_t send_base;    /* oldest unacked seqno */
  uint32_t next_seqno;   /* next seqno to send */
  uint32_t expect_seqno; /* next seqno expected from peer */

  int local_eof;       /* input side ended */
  int eof_sent;        /* EOF packet has been sent */
  int remote_eof;      /* received EOF packet */
  int output_eof_done; /* delivered EOF to output */

  int has_peer_addr; /* used by rel_demux in server mode */
  struct sockaddr_storage peer_addr;

  send_slot_t *send_slots; /* circular sender buffer */
  recv_slot_t *recv_slots; /* circular receiver buffer */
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
    if (n < 8)
      return 0;
  }
  else
  {
    if (len < 12 || len > 512)
      return 0;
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

/* slot index helpers */
static int slot_idx(rel_t *r, uint32_t seqno)
{
  return (int)((seqno - 1) % (uint32_t)r->window);
}

static uint32_t outstanding_count(rel_t *r)
{
  return r->next_seqno - r->send_base;
}

static int recv_buffer_empty(rel_t *r)
{
  int i;
  for (i = 0; i < r->window; i++)
  {
    if (r->recv_slots[i].used)
      return 0;
  }
  return 1;
}

/* destroy only when everything is finished */
static void maybe_destroy(rel_t *r)
{
  if (r->local_eof && r->eof_sent && r->remote_eof && r->output_eof_done &&
      outstanding_count(r) == 0 && recv_buffer_empty(r))
    rel_destroy(r);
}

/* process incoming cumulative ack */
static void handle_ack(rel_t *r, uint32_t ackno)
{
  uint32_t s;

  if (ackno <= r->send_base)
    return;

  if (ackno > r->next_seqno)
    return;

  for (s = r->send_base; s < ackno; s++)
  {
    int idx = slot_idx(r, s);
    r->send_slots[idx].used = 0;
  }

  r->send_base = ackno;
}

/* brief helper: any small unacked packet? */
static int has_short_unacked(rel_t *r)
{
  uint32_t s;

  for (s = r->send_base; s < r->next_seqno; s++)
  {
    int idx = slot_idx(r, s);
    if (r->send_slots[idx].used && r->send_slots[idx].len < 512)
      return 1;
  }
  return 0;
}

/* continue pending output if buffer frees up */
static void flush_pending(rel_t *r)
{
  while (1)
  {
    recv_slot_t *slot;
    uint16_t len;
    size_t data_len, left;
    int idx, wrote;

    idx = slot_idx(r, r->expect_seqno);
    slot = &r->recv_slots[idx];

    if (!slot->used || slot->seqno != r->expect_seqno)
      break;

    len = ntohs(slot->pkt.len);
    data_len = len - 12;

    if (data_len == 0)
    {
      conn_output(r->c, NULL, 0);
      r->remote_eof = 1;
      r->output_eof_done = 1;
      slot->used = 0;
      slot->off = 0;
      r->expect_seqno++;
      continue;
    }

    if (conn_bufspace(r->c) <= 0)
      break;

    left = data_len - slot->off;
    wrote = conn_output(r->c, slot->pkt.data + slot->off, left);
    if (wrote <= 0)
      break;

    slot->off += wrote;
    if (slot->off < data_len)
      break;

    slot->used = 0;
    slot->off = 0;
    r->expect_seqno++;
  }

  send_ack(r);
  maybe_destroy(r);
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
  r->window = cc->window > 0 ? cc->window : 1;
  r->timeout_ms = cc->timeout;
  r->send_base = 1;
  r->next_seqno = 1;
  r->expect_seqno = 1;
  r->send_slots = xmalloc(sizeof(send_slot_t) * r->window);
  r->recv_slots = xmalloc(sizeof(recv_slot_t) * r->window);
  memset(r->send_slots, 0, sizeof(send_slot_t) * r->window);
  memset(r->recv_slots, 0, sizeof(recv_slot_t) * r->window);

  if (ss)
  {
    r->has_peer_addr = 1;
    memcpy(&r->peer_addr, ss, sizeof(*ss));
  }

  return r;
}

void rel_destroy(rel_t *r)
{
  if (r->next)
    r->next->prev = r->prev;
  *r->prev = r->next;
  conn_destroy(r->c);

  /* Free any other allocated memory here */
  free(r->send_slots);
  free(r->recv_slots);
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
  rel_t *r;
  size_t real_len;

  if (!valid_packet(pkt, len, &real_len))
    return;

  for (r = rel_list; r; r = r->next)
  {
    if (r->has_peer_addr && addreq(&r->peer_addr, ss))
    {
      rel_recvpkt(r, pkt, real_len);
      return;
    }
  }

  if (ntohs(pkt->len) >= 12 && ntohl(pkt->seqno) == 1)
  {
    r = rel_create(NULL, ss, cc);
    if (r)
      rel_recvpkt(r, pkt, real_len);
  }
}

void rel_recvpkt(rel_t *r, packet_t *pkt, size_t n)
{
  size_t len;
  uint16_t pktlen;
  uint32_t ackno, seqno;
  size_t data_len;
  int idx;

  if (!valid_packet(pkt, n, &len))
    return;

  pktlen = ntohs(pkt->len);
  ackno = ntohl(pkt->ackno);

  /* data packets can also carry piggybacked acks */
  handle_ack(r, ackno);
  rel_read(r);
  maybe_destroy(r);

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

  /* future out-of-order packet outside window */
  if (seqno >= r->expect_seqno + (uint32_t)r->window)
  {
    send_ack(r);
    return;
  }

  idx = slot_idx(r, seqno);

  /* duplicate already buffered packet */
  if (r->recv_slots[idx].used && r->recv_slots[idx].seqno == seqno)
  {
    send_ack(r);
    return;
  }

  /* save packet in receive window */
  r->recv_slots[idx].used = 1;
  r->recv_slots[idx].seqno = seqno;
  r->recv_slots[idx].len = pktlen;
  r->recv_slots[idx].off = 0;
  memcpy(&r->recv_slots[idx].pkt, pkt, pktlen);

  /* try to deliver in-order buffered packets */
  flush_pending(r);

  (void)data_len;
}

void rel_read(rel_t *s)
{
  char buf[500];
  int n;

  while ((int)outstanding_count(s) < s->window)
  {
    send_slot_t *slot;
    uint32_t seqno;
    int idx;
    size_t pktlen;
    int short_pkt = 0;

    if (has_short_unacked(s))
      return;

    if (s->local_eof && s->eof_sent)
      return;

    n = conn_input(s->c, buf, sizeof(buf));

    if (n == 0)
      return;

    seqno = s->next_seqno;
    idx = slot_idx(s, seqno);
    slot = &s->send_slots[idx];

    if (n < 0)
    {
      /* send EOF as zero-length data packet */
      s->local_eof = 1;
      s->eof_sent = 1;
      pktlen = make_data(s, &slot->pkt, NULL, 0, seqno);
      short_pkt = 1;
    }
    else
    {
      pktlen = make_data(s, &slot->pkt, buf, n, seqno);
      if (n < 500)
        short_pkt = 1;
    }

    slot->used = 1;
    slot->seqno = seqno;
    slot->len = pktlen;
    slot->sent_at_ms = now_ms();

    conn_sendpkt(s->c, &slot->pkt, slot->len);
    s->next_seqno++;

    if (short_pkt)
      return;
  }
}

void rel_output(rel_t *r)
{
  flush_pending(r);
  rel_read(r);
  maybe_destroy(r);
}

void rel_timer()
{
  /* Retransmit any packets that need to be retransmitted */
  rel_t *r;
  long long cur;
  uint32_t s;

  cur = now_ms();

  for (r = rel_list; r; r = r->next)
  {
    for (s = r->send_base; s < r->next_seqno; s++)
    {
      int idx = slot_idx(r, s);
      send_slot_t *slot = &r->send_slots[idx];

      if (!slot->used || slot->seqno != s)
        continue;

      if (cur - slot->sent_at_ms >= r->timeout_ms)
      {
        conn_sendpkt(r->c, &slot->pkt, slot->len);
        slot->sent_at_ms = cur;
      }
    }
  }
}