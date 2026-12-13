'use strict';

const http = require('node:http');
const crypto = require('node:crypto');
const { EventEmitter } = require('node:events');

const DEFAULT_PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_PAYLOAD_BYTES = 32 * 1024;
const ROOM_IDLE_TTL_MS = 30 * 60 * 1000;
const WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const DEFAULT_TURN_TIMEOUT_MS = 30 * 1000;
const DEFAULT_AFK_TURN_TIMEOUT_MS = 4 * 1000;
const DEFAULT_ROUND_INTERMISSION_MS = 15 * 1000;
const REACTION_COOLDOWN_MS = 1200;

const ALLOWED_REACTIONS = new Set([
  'thumbsUp',
  'fire',
  'thinking',
  'oops',
  'goat',
  'hurry'
]);

// MARK: - Zero-Dependency RFC 6455 WebSocket Server (works with iOS URLSessionWebSocketTask & Render)

class BuiltinWebSocketClient extends EventEmitter {
  constructor(socket, req) {
    super();
    this.socket = socket;
    this.req = req;
    this.readyState = 1; // 1 = OPEN, 2 = CLOSING, 3 = CLOSED
    this._buffer = Buffer.alloc(0);
    this._fragOpcode = null;
    this._fragChunks = [];

    if (typeof socket.setNoDelay === 'function') {
      socket.setNoDelay(true);
    }
    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('close', () => this._cleanup());
    socket.on('error', () => this._cleanup());
  }

  _onData(chunk) {
    if (this._buffer.length + chunk.length > MAX_PAYLOAD_BYTES * 2) {
      this.close(1009, 'Payload too large');
      return;
    }
    this._buffer = Buffer.concat([this._buffer, chunk]);

    while (this._buffer.length >= 2) {
      const b0 = this._buffer[0];
      const b1 = this._buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (this._buffer.length < offset + 2) return;
        payloadLen = this._buffer.readUInt16BE(offset);
        offset += 2;
      } else if (payloadLen === 127) {
        if (this._buffer.length < offset + 8) return;
        const hi = this._buffer.readUInt32BE(offset);
        const lo = this._buffer.readUInt32BE(offset + 4);
        if (hi !== 0 || lo > MAX_PAYLOAD_BYTES) {
          this.close(1009, 'Message too big');
          return;
        }
        payloadLen = lo;
        offset += 8;
      }

      if (payloadLen > MAX_PAYLOAD_BYTES) {
        this.close(1009, 'Message too big');
        return;
      }

      const maskLen = masked ? 4 : 0;
      if (this._buffer.length < offset + maskLen + payloadLen) return;

      let maskKey = null;
      if (masked) {
        maskKey = this._buffer.subarray(offset, offset + 4);
        offset += 4;
      }

      const rawPayload = this._buffer.subarray(offset, offset + payloadLen);
      this._buffer = this._buffer.subarray(offset + payloadLen);

      const payload = Buffer.allocUnsafe(payloadLen);
      if (masked) {
        for (let i = 0; i < payloadLen; i++) {
          payload[i] = rawPayload[i] ^ maskKey[i & 3];
        }
      } else {
        rawPayload.copy(payload);
      }

      this._handleFrame(fin, opcode, payload);
    }
  }

  _handleFrame(fin, opcode, payload) {
    if (opcode === 0x8) {
      this.close(1000);
      return;
    }
    if (opcode === 0x9) {
      this._sendFrame(0x0a, payload); // Echo Ping -> Pong (required by URLSessionWebSocketTask.sendPing)
      return;
    }
    if (opcode === 0x0a) {
      return;
    }

    if (opcode === 0x1 || opcode === 0x2) {
      if (fin) {
        this.emit('message', opcode === 0x1 ? payload.toString('utf8') : payload);
      } else {
        this._fragOpcode = opcode;
        this._fragChunks = [payload];
      }
      return;
    }

    if (opcode === 0x0 && this._fragOpcode !== null) {
      this._fragChunks.push(payload);
      const total = this._fragChunks.reduce((sum, c) => sum + c.length, 0);
      if (total > MAX_PAYLOAD_BYTES) {
        this.close(1009, 'Fragmented message too big');
        return;
      }
      if (fin) {
        const full = Buffer.concat(this._fragChunks);
        const op = this._fragOpcode;
        this._fragOpcode = null;
        this._fragChunks = [];
        this.emit('message', op === 0x1 ? full.toString('utf8') : full);
      }
    }
  }

  _sendFrame(opcode, payloadBuf) {
    if (this.readyState !== 1 || this.socket.destroyed) return;
    const len = payloadBuf.length;
    let header;
    if (len < 126) {
      header = Buffer.allocUnsafe(2);
      header[0] = 0x80 | opcode;
      header[1] = len;
    } else if (len < 65536) {
      header = Buffer.allocUnsafe(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.allocUnsafe(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeUInt32BE(0, 2);
      header.writeUInt32BE(len, 6);
    }
    try {
      this.socket.write(Buffer.concat([header, payloadBuf]));
    } catch {
      this._cleanup();
    }
  }

  send(data) {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
    this._sendFrame(0x1, buf);
  }

  close(code = 1000, reason = '') {
    if (this.readyState >= 2) return;
    this.readyState = 2;
    try {
      const reasonBuf = Buffer.from(reason, 'utf8');
      const payload = Buffer.allocUnsafe(2 + reasonBuf.length);
      payload.writeUInt16BE(code, 0);
      reasonBuf.copy(payload, 2);
      this._sendFrame(0x8, payload);
    } catch {
      // Ignore socket close write races
    }
    try {
      this.socket.end();
    } catch {
      // Ignore
    }
    this._cleanup();
  }

  _cleanup() {
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.emit('close');
  }
}

function attachWebSocketUpgrade(httpServer, onConnection) {
  httpServer.on('upgrade', (req, socket) => {
    const upgradeHeader = (req.headers.upgrade || '').toLowerCase();
    const key = req.headers['sec-websocket-key'];
    if (upgradeHeader !== 'websocket' || !key) {
      socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
      socket.destroy();
      return;
    }

    const accept = crypto
      .createHash('sha1')
      .update(key + WS_MAGIC)
      .digest('base64');

    socket.write(
      [
        'HTTP/1.1 101 Switching Protocols',
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Accept: ${accept}`,
        '\r\n'
      ].join('\r\n')
    );

    const client = new BuiltinWebSocketClient(socket, req);
    onConnection(client, req);
  });
}

// MARK: - Kozel Constants & Rules (1-to-1 match with Swift KozelRules & KozelEngine)

const SUITS = ['♠', '♣', '♥', '♦'];
const SUIT_ORDER = { '♠': 0, '♥': 1, '♣': 2, '♦': 3 };
const RANK_POINTS = { 0: 0, 1: 0, 2: 0, 3: 0, 4: 2, 5: 3, 6: 4, 7: 10, 8: 11 }; // 6..9, J, Q, K, 10, A
const SPAS_BY_MODE = { 2: 41, 3: 31, 4: 41, 6: 31 };
const PENALTY_LIMIT = 24;

function teamCountForMode(mode) {
  if (mode === 4) return 2;
  if (mode === 6) return 3;
  return mode;
}

function teamIndexForSeat(mode, seat) {
  if (mode === 4) return seat % 2;
  if (mode === 6) return seat % 3;
  return seat;
}

function cardPoints(card) {
  return RANK_POINTS[card.rank] || 0;
}

function cardKey(card) {
  return `${card.rank}:${card.suit}`;
}

function isShakhaCard(c) {
  return Boolean(c && c.suit === '♣' && c.rank === 0);
}

function cardBeats(a, b, trump) {
  if (a.suit === b.suit) return a.rank > b.rank;
  return a.suit === trump && b.suit !== trump;
}

function cardBeatsV(a, b, trump, opts = {}) {
  if (opts.variant === 'shakha') {
    if (isShakhaCard(b) && !opts.targetIsLead) return false; // шаху-бьющую не перебить
    if (isShakhaCard(a)) return true; // шаха бьёт что угодно
  }
  return cardBeats(a, b, trump);
}

function cardKeepCost(card, trump, variant = 'classic') {
  if (variant === 'shakha' && isShakhaCard(card)) return 300;
  return (card.suit === trump ? 100 : 0) + cardPoints(card) * 3 + card.rank;
}

function sortHand(cards, trump) {
  return [...cards].sort((a, b) => {
    const at = a.suit === trump ? 1 : 0;
    const bt = b.suit === trump ? 1 : 0;
    if (at !== bt) return at - bt;
    if (a.suit !== b.suit) return SUIT_ORDER[a.suit] - SUIT_ORDER[b.suit];
    return a.rank - b.rank;
  });
}

function fullShuffledDeck36() {
  const deck = [];
  for (const suit of SUITS) {
    for (let rank = 0; rank <= 8; rank++) {
      deck.push({ suit, rank });
    }
  }
  for (let i = deck.length - 1; i > 0; i--) {
    const j = crypto.randomInt(0, i + 1);
    [deck[i], deck[j]] = [deck[j], deck[i]];
  }
  return deck;
}

function isValidLead(cards, maxLeadCount) {
  if (!Array.isArray(cards) || cards.length === 0 || cards.length > maxLeadCount) return false;
  if (cards.length === 1) return true;
  const allSameRank = cards.every((c) => c.rank === cards[0].rank);
  if (allSameRank) return true;
  return cards.every((c) => c.suit === cards[0].suit);
}

function canBeat(attackers, target, trump, opts = {}) {
  if (!Array.isArray(attackers) || !Array.isArray(target)) return false;
  if (attackers.length !== target.length || attackers.length === 0) return false;
  const variant = opts.variant || 'classic';
  if (variant !== 'shakha') {
    const targetTrumps = target.filter((c) => c.suit === trump).length;
    const attackerTrumps = attackers.filter((c) => c.suit === trump).length;
    if (attackerTrumps < targetTrumps) return false;
    if (attackers.length === 1) return cardBeatsV(attackers[0], target[0], trump, opts);
  }

  const orderedTargets = [...target].sort((a, b) => cardKeepCost(b, trump, variant) - cardKeepCost(a, trump, variant));
  const used = new Array(attackers.length).fill(false);

  function match(idx) {
    if (idx === orderedTargets.length) return true;
    const t = orderedTargets[idx];
    for (let i = 0; i < attackers.length; i++) {
      if (!used[i] && cardBeatsV(attackers[i], t, trump, opts)) {
        used[i] = true;
        if (match(idx + 1)) return true;
        used[i] = false;
      }
    }
    return false;
  }
  return match(0);
}

function findCheapestBeatingCombo(hand, target, trump, opts = {}) {
  const count = target.length;
  if (!Array.isArray(hand) || hand.length < count || count <= 0) return null;
  const variant = opts.variant || 'classic';
  const sorted = [...hand].sort((a, b) => cardKeepCost(a, trump, variant) - cardKeepCost(b, trump, variant));
  const orderedTargets = [...target].sort((a, b) => cardKeepCost(b, trump, variant) - cardKeepCost(a, trump, variant));
  const used = new Array(sorted.length).fill(false);
  const chosen = [];

  function search(idx) {
    if (idx === orderedTargets.length) return true;
    const t = orderedTargets[idx];
    for (let i = 0; i < sorted.length; i++) {
      if (!used[i] && cardBeatsV(sorted[i], t, trump, opts)) {
        used[i] = true;
        chosen.push(sorted[i]);
        if (search(idx + 1)) return true;
        chosen.pop();
        used[i] = false;
      }
    }
    return false;
  }
  return search(0) ? chosen : null;
}

function hasAnyBeatingCombo(hand, target, trump, opts = {}) {
  return findCheapestBeatingCombo(hand, target, trump, opts) !== null;
}

function buildStockAndInitialTrump(remainingCards, lastDealtCard) {
  if (remainingCards.length === 0) {
    return {
      stock: [],
      trumpSuit: lastDealtCard.suit,
      placement: { sixPlayerFixed: { _0: lastDealtCard } }
    };
  }
  const pool = [...remainingCards];
  const revealed = pool.shift();
  const initialSuit = revealed.suit;

  if (revealed.rank === 8) {
    const items = [{ card: revealed, isFaceUpOnTop: true, isHalfOpenTrumpMarker: false, triggersTrumpChangeWhenDrawn: false }];
    for (const c of pool) {
      items.push({ card: c, isFaceUpOnTop: false, isHalfOpenTrumpMarker: false, triggersTrumpChangeWhenDrawn: false });
    }
    return {
      stock: items,
      trumpSuit: initialSuit,
      placement: { topAcePermanent: { _0: revealed } }
    };
  }

  if (revealed.rank === 0) {
    const items = pool.map((c) => ({ card: c, isFaceUpOnTop: false, isHalfOpenTrumpMarker: false, triggersTrumpChangeWhenDrawn: false }));
    if (items.length === 0) {
      items.push({ card: revealed, isFaceUpOnTop: false, isHalfOpenTrumpMarker: true, triggersTrumpChangeWhenDrawn: false });
    } else {
      items[items.length - 1].triggersTrumpChangeWhenDrawn = true;
      items.splice(items.length - 1, 0, {
        card: revealed,
        isFaceUpOnTop: false,
        isHalfOpenTrumpMarker: true,
        triggersTrumpChangeWhenDrawn: false
      });
    }
    return {
      stock: items,
      trumpSuit: initialSuit,
      placement: { penultimateSixHalfOpen: { _0: revealed } }
    };
  }

  const items = pool.map((c) => ({ card: c, isFaceUpOnTop: false, isHalfOpenTrumpMarker: false, triggersTrumpChangeWhenDrawn: false }));
  if (items.length === 0) {
    items.push({ card: revealed, isFaceUpOnTop: false, isHalfOpenTrumpMarker: true, triggersTrumpChangeWhenDrawn: false });
  } else {
    const faceDownBefore = Math.min(5, items.length - 1);
    items[faceDownBefore].triggersTrumpChangeWhenDrawn = true;
    items.splice(faceDownBefore, 0, {
      card: revealed,
      isFaceUpOnTop: false,
      isHalfOpenTrumpMarker: true,
      triggersTrumpChangeWhenDrawn: false
    });
  }
  return {
    stock: items,
    trumpSuit: initialSuit,
    placement: { sixthCardHalfOpen: { _0: revealed } }
  };
}

function buildShakhaStockAndTrump(remainingCards, lastDealtCard) {
  if (remainingCards.length === 0) {
    return {
      stock: [],
      trumpSuit: lastDealtCard.suit,
      placement: { sixPlayerFixed: { _0: lastDealtCard } },
      trumpCard: lastDealtCard
    };
  }
  const pool = [...remainingCards];
  const revealed = pool.shift();
  const insertAt = crypto.randomInt(0, pool.length + 1);
  pool.splice(insertAt, 0, revealed);
  const items = pool.map((c) => ({
    card: c,
    isFaceUpOnTop: false,
    isHalfOpenTrumpMarker: false,
    triggersTrumpChangeWhenDrawn: false
  }));
  return {
    stock: items,
    trumpSuit: revealed.suit,
    placement: { shakhaHiddenRandom: { _0: revealed } },
    trumpCard: revealed
  };
}

// MARK: - Smart Tactical Bot AI (for AFK / Disconnected Auto-Move, 1-to-1 with Swift KozelBotAI)

function chooseSmartBotMove(match, seat) {
  const hand = match.players[seat].hand;
  const trump = match.trumpSuit;
  const variant = match.variant || 'classic';
  const opts = match.ruleOpts ? match.ruleOpts() : { variant, targetIsLead: true };
  const myTeam = teamIndexForSeat(match.mode, seat);
  const stockEmpty = match.stock.length === 0;

  if (!match.currentTrick) {
    return { kind: 'lead', cards: pickBestLead(hand, trump, match.maxLeadCount, stockEmpty, variant) };
  }

  const trick = match.currentTrick;
  const def = match.deficit(seat);
  const winnerTeam = teamIndexForSeat(match.mode, trick.currentWinnerSeat);
  const partnerIsWinning = winnerTeam === myTeam && trick.currentWinnerSeat !== seat;

  if (def === 0) {
    if (winnerTeam === myTeam) return { kind: 'pass' };
    const beatCombo = findCheapestBeatingCombo(hand, trick.currentWinningCards, trump, opts);
    if (!beatCombo) return { kind: 'pass' };
    const potPts = trick.allPotCards.reduce((s, c) => s + cardPoints(c), 0);
    const spendCost = beatCombo.reduce((s, c) => s + cardKeepCost(c, trump, variant), 0);
    if (potPts >= 10 || stockEmpty || spendCost < 115 * beatCombo.length) {
      return { kind: 'beat', cards: beatCombo };
    }
    return { kind: 'pass' };
  }

  const count = trick.batchSize;
  if (partnerIsWinning) {
    const partnerSafe = trick.currentWinningCards.every(
      (c) => (variant === 'shakha' && isShakhaCard(c)) || (c.suit === trump && c.rank >= 6) || c.rank === 8
    );
    return { kind: 'slough', cards: pickPartnerGiftOrTrash(hand, count, trump, partnerSafe, variant) };
  }

  const beatCombo = findCheapestBeatingCombo(hand, trick.currentWinningCards, trump, opts);
  if (beatCombo) {
    const potPts = trick.allPotCards.reduce((s, c) => s + cardPoints(c), 0);
    const usesHeavyTrump = beatCombo.some((c) => c.suit === trump && cardPoints(c) >= 10);
    if (potPts === 0 && !stockEmpty && usesHeavyTrump) {
      const trash = pickCheapestTrash(hand, count, trump, variant);
      if (trash.reduce((s, c) => s + cardPoints(c), 0) === 0) {
        return { kind: 'slough', cards: trash };
      }
    }
    return { kind: 'beat', cards: beatCombo };
  }

  return { kind: 'slough', cards: pickCheapestTrash(hand, count, trump, variant) };
}

function pickBestLead(hand, trump, maxCount, stockEmpty, variant = 'classic') {
  if (hand.length === 0) return [];
  const candidates =
    variant === 'shakha' && hand.some((c) => !isShakhaCard(c))
      ? hand.filter((c) => !isShakhaCard(c))
      : hand;

  const nonTrumpAces = candidates.filter((c) => c.rank === 8 && c.suit !== trump);
  if (nonTrumpAces.length > 0) {
    return nonTrumpAces.slice(0, maxCount);
  }

  for (const suit of SUITS) {
    if (suit === trump) continue;
    const suited = candidates.filter((c) => c.suit === suit).sort((a, b) => b.rank - a.rank);
    if (suited.length >= 2 && suited[0].rank === 8 && suited[1].rank === 7 && maxCount >= 2) {
      return [suited[0], suited[1]];
    }
  }

  if (maxCount >= 2) {
    const byRank = new Map();
    for (const c of candidates) {
      if (c.suit !== trump && cardPoints(c) === 0) {
        const arr = byRank.get(c.rank) || [];
        arr.push(c);
        byRank.set(c.rank, arr);
      }
    }
    const pairs = [...byRank.values()].filter((arr) => arr.length >= 2).sort((a, b) => a[0].rank - b[0].rank);
    if (pairs.length > 0) {
      return pairs[0].slice(0, Math.min(pairs[0].length, maxCount));
    }
  }

  if (stockEmpty) {
    const topTrump = candidates.find((c) => c.suit === trump && c.rank === 8);
    if (topTrump) return [topTrump];
  }

  const sorted = [...candidates].sort((a, b) => {
    const pa = a.suit !== trump && a.rank === 7 ? 90 : cardKeepCost(a, trump, variant);
    const pb = b.suit !== trump && b.rank === 7 ? 90 : cardKeepCost(b, trump, variant);
    return pa - pb;
  });
  return [sorted[0]];
}

function pickCheapestTrash(hand, count, trump, variant = 'classic') {
  const sorted = [...hand].sort((a, b) => {
    const pa =
      (variant === 'shakha' && isShakhaCard(a) ? 1000 : 0) +
      (a.suit === trump ? 500 : 0) +
      cardPoints(a) * 20 +
      a.rank;
    const pb =
      (variant === 'shakha' && isShakhaCard(b) ? 1000 : 0) +
      (b.suit === trump ? 500 : 0) +
      cardPoints(b) * 20 +
      b.rank;
    return pa - pb;
  });
  return sorted.slice(0, count);
}

function pickPartnerGiftOrTrash(hand, count, trump, partnerSafe, variant = 'classic') {
  if (!partnerSafe) return pickCheapestTrash(hand, count, trump, variant);
  const giftScore = (c) => {
    if (variant === 'shakha' && isShakhaCard(c)) return -1000;
    if (c.suit === trump) return -100 - c.rank;
    if (c.rank === 8) return 15;
    if (c.rank === 7) return 50;
    return cardPoints(c) * 5 - c.rank;
  };
  return [...hand].sort((a, b) => giftScore(b) - giftScore(a)).slice(0, count);
}

// MARK: - Authoritative Match Engine

class KozelServerMatch {
  constructor(mode, seatInfos, variant = 'classic') {
    this.mode = mode;
    this.variant = variant === 'shakha' ? 'shakha' : 'classic';
    this.roundNumber = 0;
    this.teamPenalties = new Array(teamCountForMode(mode)).fill(0);
    this.players = seatInfos.map((info, seatIndex) => ({
      seatIndex,
      token: info.token,
      name: info.name,
      isBot: Boolean(info.isBot),
      isAutoPlay: false,
      consecutiveTimeouts: 0,
      teamIndex: teamIndexForSeat(mode, seatIndex),
      hand: [],
      tricksWonCount: 0,
      capturedCards: [],
      isConnected: info.isConnected
    }));
    this.stock = [];
    this.trumpSuit = '♥';
    this.trumpCard = null;
    this.initialPlacement = { topAcePermanent: { _0: { suit: '♥', rank: 8 } } };
    this.trumpHasChanged = false;
    this.latestTrumpChange = null;
    const initialRandomSeat = crypto.randomInt(0, this.mode);
    this.activeTurnSeat = initialRandomSeat;
    this.nextRoundStarterSeat = initialRandomSeat;
    this.lastTrickWinnerSeat = null;
    this.currentTrick = null;
    this.latestTrickAction = null;
    this.lastResolvedTrick = null;
    this.lastCompletedRound = null;
    this.isMatchOver = false;

    // Timers & Multiplayer Voting metadata
    this.turnDeadlineAt = null;
    this.turnDurationMs = null;
    this.roundIntermissionDeadlineAt = null;
    this.nextRoundVotes = new Set();
    this.rematchVotes = new Set();

    this.startNewRound();
  }

  get maxLeadCount() {
    const sizes = this.players.map((p) => p.hand.length).filter((n) => n > 0);
    return sizes.length > 0 ? Math.min(...sizes) : 0;
  }

  startNewRound() {
    if (this.isMatchOver) return;
    this.roundNumber += 1;
    this.lastCompletedRound = null;
    this.currentTrick = null;
    this.latestTrickAction = null;
    this.lastResolvedTrick = null;
    this.latestTrumpChange = null;
    this.trumpHasChanged = false;
    this.nextRoundVotes.clear();
    this.roundIntermissionDeadlineAt = null;

    const deck = fullShuffledDeck36();
    for (const p of this.players) {
      p.hand = [];
      p.tricksWonCount = 0;
      p.capturedCards = [];
    }

    let lastDealt = deck[0];
    for (let r = 0; r < 6; r++) {
      for (let off = 0; off < this.mode; off++) {
        const seat = (this.nextRoundStarterSeat + off) % this.mode;
        const c = deck.shift();
        lastDealt = c;
        this.players[seat].hand.push(c);
      }
    }

    const setup =
      this.variant === 'shakha'
        ? buildShakhaStockAndTrump(deck, lastDealt)
        : buildStockAndInitialTrump(deck, lastDealt);
    this.stock = setup.stock;
    this.trumpSuit = setup.trumpSuit;
    this.trumpCard = this.variant === 'shakha' ? setup.trumpCard : null;
    this.initialPlacement = setup.placement;

    for (const p of this.players) {
      p.hand = sortHand(p.hand, this.trumpSuit);
    }
    this.activeTurnSeat = this.nextRoundStarterSeat;
  }

  containsAll(cards, hand) {
    if (!Array.isArray(cards)) return false;
    const handSet = new Set(hand.map(cardKey));
    const seen = new Set();
    for (const c of cards) {
      if (!c || typeof c.rank !== 'number' || typeof c.suit !== 'string') return false;
      const k = cardKey(c);
      if (!handSet.has(k) || seen.has(k)) return false;
      seen.add(k);
    }
    return true;
  }

  removeCards(cards, seat) {
    const removeSet = new Set(cards.map(cardKey));
    this.players[seat].hand = this.players[seat].hand.filter((c) => !removeSet.has(cardKey(c)));
  }

  deficit(seat) {
    if (!this.currentTrick) return 0;
    return Math.max(0, this.currentTrick.requiredContribution - (this.currentTrick.contributions[seat] || 0));
  }

  allEqualized() {
    if (!this.currentTrick) return true;
    for (let s = 0; s < this.mode; s++) {
      if ((this.currentTrick.contributions[s] || 0) !== this.currentTrick.requiredContribution) return false;
    }
    return true;
  }

  canRaiseFurther() {
    if (!this.currentTrick) return false;
    return this.currentTrick.requiredContribution + this.currentTrick.batchSize <= this.currentTrick.maxCardsPerPlayerInTrick;
  }

  ruleOpts() {
    return {
      variant: this.variant,
      targetIsLead: Boolean(this.currentTrick && this.currentTrick.faceUpBatches.length === 1)
    };
  }

  canSeatRebeat(seat) {
    if (!this.currentTrick) return false;
    if (this.deficit(seat) !== 0 || !this.canRaiseFurther()) return false;
    if (teamIndexForSeat(this.mode, this.currentTrick.currentWinnerSeat) === teamIndexForSeat(this.mode, seat)) {
      return false;
    }
    return hasAnyBeatingCombo(this.players[seat].hand, this.currentTrick.currentWinningCards, this.trumpSuit, this.ruleOpts());
  }

  isSeatOfferedRebeat(seat) {
    if (!this.currentTrick) return false;
    if (this.deficit(seat) !== 0 || !this.canRaiseFurther()) return false;
    return teamIndexForSeat(this.mode, this.currentTrick.currentWinnerSeat) !== teamIndexForSeat(this.mode, seat);
  }

  playLead(seat, cards) {
    if (this.lastCompletedRound || this.isMatchOver) throw new Error('Раунд завершён.');
    if (this.currentTrick || seat !== this.activeTurnSeat) throw new Error('Сейчас не ваш ход.');
    if (!this.containsAll(cards, this.players[seat].hand)) throw new Error('Карт нет на руках.');
    if (!isValidLead(cards, this.maxLeadCount)) throw new Error('Недопустимая комбинация захода.');

    const minHand = this.maxLeadCount;
    this.removeCards(cards, seat);
    const ordered = sortHand(cards, this.trumpSuit);

    const contributions = {};
    for (let s = 0; s < this.mode; s++) {
      contributions[s] = s === seat ? ordered.length : 0;
    }

    this.currentTrick = {
      leaderSeat: seat,
      batchSize: ordered.length,
      maxCardsPerPlayerInTrick: minHand,
      requiredContribution: ordered.length,
      contributions,
      currentWinnerSeat: seat,
      currentWinningCards: ordered,
      faceUpBatches: [ordered],
      allPotCards: [...ordered]
    };
    this.latestTrickAction = {
      id: crypto.randomUUID(),
      seatIndex: seat,
      playerName: this.players[seat].name,
      kind: 'lead',
      faceUpCards: ordered,
      cardCount: ordered.length
    };

    this.advanceTurnOrFinishTrick(seat);
  }

  playResponse(seat, cards, intendToBeat) {
    if (this.lastCompletedRound || this.isMatchOver) throw new Error('Раунд завершён.');
    if (!this.currentTrick || seat !== this.activeTurnSeat) throw new Error('Сейчас не ваш ход.');
    if (!this.containsAll(cards, this.players[seat].hand)) throw new Error('Карт нет на руках.');

    const trick = this.currentTrick;
    if (cards.length !== trick.batchSize) throw new Error(`Нужно выбрать ровно ${trick.batchSize} карт(ы).`);

    const def = this.deficit(seat);
    if (def === 0) {
      if (!intendToBeat || !this.canRaiseFurther() || !canBeat(cards, trick.currentWinningCards, this.trumpSuit, this.ruleOpts())) {
        throw new Error('Карты не бьют старшие на кону.');
      }
      this.removeCards(cards, seat);
      const ordered = sortHand(cards, this.trumpSuit);
      const newTotal = (trick.contributions[seat] || 0) + trick.batchSize;
      trick.contributions[seat] = newTotal;
      trick.requiredContribution = newTotal;
      trick.currentWinnerSeat = seat;
      trick.currentWinningCards = ordered;
      trick.faceUpBatches.push(ordered);
      trick.allPotCards.push(...ordered);
      this.latestTrickAction = {
        id: crypto.randomUUID(),
        seatIndex: seat,
        playerName: this.players[seat].name,
        kind: 'rebeat',
        faceUpCards: ordered,
        cardCount: ordered.length
      };
      this.advanceTurnOrFinishTrick(seat);
      return;
    }

    if (intendToBeat) {
      if (!canBeat(cards, trick.currentWinningCards, this.trumpSuit, this.ruleOpts())) {
        throw new Error('Карты не бьют старшие на кону.');
      }
      this.removeCards(cards, seat);
      const ordered = sortHand(cards, this.trumpSuit);
      trick.contributions[seat] = (trick.contributions[seat] || 0) + trick.batchSize;
      trick.currentWinnerSeat = seat;
      trick.currentWinningCards = ordered;
      trick.faceUpBatches.push(ordered);
      trick.allPotCards.push(...ordered);
      this.latestTrickAction = {
        id: crypto.randomUUID(),
        seatIndex: seat,
        playerName: this.players[seat].name,
        kind: 'beat',
        faceUpCards: ordered,
        cardCount: ordered.length
      };
    } else {
      this.removeCards(cards, seat);
      trick.contributions[seat] = (trick.contributions[seat] || 0) + trick.batchSize;
      trick.allPotCards.push(...cards);
      this.latestTrickAction = {
        id: crypto.randomUUID(),
        seatIndex: seat,
        playerName: this.players[seat].name,
        kind: 'slough',
        faceUpCards: [],
        cardCount: trick.batchSize
      };
    }

    this.advanceTurnOrFinishTrick(seat);
  }

  passRebeat(seat) {
    if (this.lastCompletedRound || this.isMatchOver) throw new Error('Раунд завершён.');
    if (!this.currentTrick || seat !== this.activeTurnSeat) throw new Error('Сейчас не ваш ход.');
    if (this.deficit(seat) !== 0) throw new Error('Сначала закройте карты для равного счёта.');
    this.latestTrickAction = {
      id: crypto.randomUUID(),
      seatIndex: seat,
      playerName: this.players[seat].name,
      kind: 'pass',
      faceUpCards: [],
      cardCount: 0
    };
    this.advanceTurnOrFinishTrick(seat);
  }

  executeAutoBotTurn() {
    if (this.lastCompletedRound || this.isMatchOver) return false;
    const seat = this.activeTurnSeat;
    const decision = chooseSmartBotMove(this, seat);
    if (decision.kind === 'lead' && decision.cards.length > 0) {
      this.playLead(seat, decision.cards);
      return true;
    }
    if (decision.kind === 'beat') {
      this.playResponse(seat, decision.cards, true);
      return true;
    }
    if (decision.kind === 'slough') {
      this.playResponse(seat, decision.cards, false);
      return true;
    }
    if (decision.kind === 'pass') {
      this.passRebeat(seat);
      return true;
    }
    return false;
  }

  advanceTurnOrFinishTrick(afterSeat) {
    const trick = this.currentTrick;
    if (!trick) return;

    if (!this.allEqualized()) {
      for (let step = 1; step <= this.mode; step++) {
        const cand = (afterSeat + step) % this.mode;
        if (this.deficit(cand) > 0) {
          this.activeTurnSeat = cand;
          return;
        }
      }
    }

    if (!this.canRaiseFurther()) {
      this.completeCurrentTrick();
      return;
    }

    let cursor = (afterSeat + 1) % this.mode;
    let safety = 0;
    while (cursor !== trick.currentWinnerSeat && safety < this.mode) {
      if (this.isSeatOfferedRebeat(cursor)) {
        this.activeTurnSeat = cursor;
        return;
      }
      cursor = (cursor + 1) % this.mode;
      safety++;
    }

    this.completeCurrentTrick();
  }

  completeCurrentTrick() {
    const trick = this.currentTrick;
    if (!trick) return;
    const winner = trick.currentWinnerSeat;
    const prevFaceUp =
      trick.faceUpBatches.length >= 2 ? trick.faceUpBatches[trick.faceUpBatches.length - 2] : [];
    const closedCnt = Math.max(
      0,
      trick.allPotCards.length - trick.currentWinningCards.length - prevFaceUp.length
    );
    const finalAction = this.latestTrickAction || {
      id: crypto.randomUUID(),
      seatIndex: winner,
      playerName: this.players[winner].name,
      kind: 'beat',
      faceUpCards: trick.currentWinningCards,
      cardCount: trick.currentWinningCards.length
    };
    this.lastResolvedTrick = {
      id: crypto.randomUUID(),
      winnerSeat: winner,
      winnerName: this.players[winner].name,
      winningCards: trick.currentWinningCards,
      previousWinningCards: prevFaceUp,
      closedCardCount: closedCnt,
      totalPotCardCount: trick.allPotCards.length,
      finalAction
    };

    this.players[winner].tricksWonCount += 1;
    this.players[winner].capturedCards.push(...trick.allPotCards);
    this.lastTrickWinnerSeat = winner;
    this.currentTrick = null;

    this.drawFromStockStarting(winner);
    for (const p of this.players) {
      p.hand = sortHand(p.hand, this.trumpSuit);
    }

    const withCards = this.players.filter((p) => p.hand.length > 0);
    if (this.stock.length === 0 && withCards.length < this.mode) {
      for (const p of this.players) {
        if (p.hand.length > 0) {
          this.players[winner].capturedCards.push(...p.hand);
          p.hand = [];
        }
      }
      this.finishRound();
      return;
    }
    if (withCards.length === 0) {
      this.finishRound();
      return;
    }
    this.activeTurnSeat = winner;
  }

  drawFromStockStarting(winnerSeat) {
    let lastDrawn = null;
    while (this.stock.length > 0) {
      let drewAny = false;
      for (let off = 0; off < this.mode; off++) {
        if (this.stock.length === 0) break;
        const seat = (winnerSeat + off) % this.mode;
        if (this.players[seat].hand.length < 6) {
          const item = this.stock.shift();
          this.players[seat].hand.push(item.card);
          drewAny = true;
          lastDrawn = { card: item.card, seat };

          if (this.variant !== 'shakha' && item.triggersTrumpChangeWhenDrawn && !this.trumpHasChanged) {
            const oldSuit = this.trumpSuit;
            this.trumpSuit = item.card.suit;
            this.trumpHasChanged = true;
            this.latestTrumpChange = {
              id: crypto.randomUUID(),
              playerSeat: seat,
              playerName: this.players[seat].name,
              revealedCard: item.card,
              oldSuit,
              newSuit: item.card.suit
            };
          }
        }
      }
      if (!drewAny) break;
    }

    if (this.variant === 'shakha' && lastDrawn) {
      const oldSuit = this.trumpSuit;
      this.trumpSuit = lastDrawn.card.suit;
      this.trumpCard = lastDrawn.card;
      this.trumpHasChanged = true;
      this.latestTrumpChange = {
        id: crypto.randomUUID(),
        playerSeat: lastDrawn.seat,
        playerName: this.players[lastDrawn.seat].name,
        revealedCard: lastDrawn.card,
        oldSuit,
        newSuit: lastDrawn.card.suit
      };
    }
  }

  initialTrumpMultiplier() {
    const p = this.initialPlacement || {};
    const card =
      p.topAcePermanent?._0 ||
      p.penultimateSixHalfOpen?._0 ||
      p.sixthCardHalfOpen?._0 ||
      p.shakhaHiddenRandom?._0 ||
      p.sixPlayerFixed?._0;
    if (card && (card.rank === 8 || card.rank === 0)) {
      return 2;
    }
    return 1;
  }

  finishRound() {
    this.turnDeadlineAt = null;
    this.turnDurationMs = null;

    const spas = SPAS_BY_MODE[this.mode];
    const multiplier = this.initialTrumpMultiplier();
    const tCount = teamCountForMode(this.mode);
    const tPoints = new Array(tCount).fill(0);
    const tTricks = new Array(tCount).fill(0);

    for (const p of this.players) {
      tPoints[p.teamIndex] += p.capturedCards.reduce((sum, c) => sum + cardPoints(c), 0);
      tTricks[p.teamIndex] += p.tricksWonCount;
    }

    const maxPoints = Math.max(...tPoints);
    const topTeams = [];
    for (let t = 0; t < tCount; t++) {
      if (tPoints[t] === maxPoints) topTeams.push(t);
    }
    const isTie = topTeams.length > 1;

    const results = [];
    for (let t = 0; t < tCount; t++) {
      const members = this.players.filter((p) => p.teamIndex === t).map((p) => p.name);
      const pts = tPoints[t];
      const tricks = tTricks[t];
      let basePenalty = 0;
      let badge = 'Победа раунда';

      if (pts === maxPoints) {
        basePenalty = 0;
        badge = isTie ? 'Ничья (ровно)' : 'Победа раунда';
      } else if (tricks === 0) {
        basePenalty = 6;
        badge = 'Без взяток (+6)';
      } else if (pts < spas) {
        basePenalty = 4;
        badge = 'Без спаса (+4)';
      } else {
        basePenalty = 2;
        badge = 'Со спасом (+2)';
      }

      const penalty = basePenalty * multiplier;
      this.teamPenalties[t] += penalty;
      results.push({
        teamIndex: t,
        teamTitle: members.join(' + '),
        memberNames: members,
        tricksWon: tricks,
        cardPoints: pts,
        penaltyAdded: penalty,
        totalPenaltyAfterRound: this.teamPenalties[t],
        badge
      });
    }

    // Следующий раунд начинает победитель предыдущей катки (в 2v2 / 2v2v2 — тот из победившей команды,
    // кто забрал последнюю взятку, иначе набравший больше очков в команде)
    if (
      typeof this.lastTrickWinnerSeat === 'number' &&
      topTeams.includes(teamIndexForSeat(this.mode, this.lastTrickWinnerSeat))
    ) {
      this.nextRoundStarterSeat = this.lastTrickWinnerSeat;
    } else {
      const firstWinTeam = topTeams[0] ?? 0;
      const teamPlayers = this.players.filter((p) => p.teamIndex === firstWinTeam);
      teamPlayers.sort(
        (a, b) =>
          b.capturedCards.reduce((s, c) => s + cardPoints(c), 0) -
          a.capturedCards.reduce((s, c) => s + cardPoints(c), 0)
      );
      if (teamPlayers[0]) this.nextRoundStarterSeat = teamPlayers[0].seatIndex;
    }

    const losingKozelTeams = [];
    for (let t = 0; t < tCount; t++) {
      if (this.teamPenalties[t] >= PENALTY_LIMIT) losingKozelTeams.push(t);
    }
    const matchFinished = losingKozelTeams.length > 0;
    const minPen = Math.min(...this.teamPenalties);
    const winningTeams = matchFinished
      ? this.teamPenalties.map((pen, idx) => (pen === minPen ? idx : -1)).filter((x) => x >= 0)
      : [];

    if (matchFinished) this.isMatchOver = true;

    this.lastCompletedRound = {
      id: crypto.randomUUID(),
      roundNumber: this.roundNumber,
      spasThreshold: spas,
      penaltyMultiplier: multiplier,
      teamResults: results,
      matchFinished,
      losingKozelTeams,
      winningTeams
    };
  }

  /// Античит-снимок строго для `viewerSeat` (без чужих карт, скрытого прикупа и закрытых карт на кону!)
  toPublicSnapshot(viewerSeat, roomMeta = {}) {
    const markerIdx = this.stock.findIndex((x) => x.isHalfOpenTrumpMarker);
    const topFaceUp = this.stock.length > 0 && this.stock[0].isFaceUpOnTop;
    let exposedCard = null;
    if (topFaceUp) exposedCard = this.stock[0].card;
    else if (markerIdx >= 0) exposedCard = this.stock[markerIdx].card;

    let publicTrick = null;
    if (this.currentTrick) {
      const stringContribs = {};
      for (const [k, v] of Object.entries(this.currentTrick.contributions)) {
        stringContribs[String(k)] = v;
      }
      const prevFaceUp =
        this.currentTrick.faceUpBatches.length >= 2
          ? this.currentTrick.faceUpBatches[this.currentTrick.faceUpBatches.length - 2]
          : null;
      publicTrick = {
        leaderSeat: this.currentTrick.leaderSeat,
        batchSize: this.currentTrick.batchSize,
        maxCardsPerPlayerInTrick: this.currentTrick.maxCardsPerPlayerInTrick,
        requiredContribution: this.currentTrick.requiredContribution,
        contributions: stringContribs,
        currentWinnerSeat: this.currentTrick.currentWinnerSeat,
        currentWinningCards: this.currentTrick.currentWinningCards,
        previousWinningCards: prevFaceUp,
        lastAction: this.latestTrickAction,
        totalPotCardCount: this.currentTrick.allPotCards.length
      };
    }

    const now = Date.now();
    const turnRemainingMs =
      this.turnDeadlineAt && !this.lastCompletedRound && !this.isMatchOver
        ? Math.max(0, this.turnDeadlineAt - now)
        : null;
    const roundIntermissionRemainingMs =
      this.roundIntermissionDeadlineAt && this.lastCompletedRound && !this.isMatchOver
        ? Math.max(0, this.roundIntermissionDeadlineAt - now)
        : null;
    const connectedCount = Math.max(1, this.players.filter((p) => p.isConnected).length);

    return {
      mode: this.mode,
      variant: this.variant,
      roundNumber: this.roundNumber,
      viewerSeat,
      myHand: this.players[viewerSeat].hand,
      seats: this.players.map((p) => ({
        seatIndex: p.seatIndex,
        name: p.name,
        isBot: Boolean(p.isBot || p.isAutoPlay),
        isAutoPlay: Boolean(p.isAutoPlay),
        teamIndex: p.teamIndex,
        handCount: p.hand.length,
        tricksWonCount: p.tricksWonCount,
        isConnected: p.isConnected
      })),
      teamPenalties: [...this.teamPenalties],
      stockCount: this.stock.length,
      exposedStockCard: exposedCard,
      isExposedStockCardOnTop: topFaceUp,
      cardsAboveHalfOpenMarker: markerIdx >= 0 ? markerIdx : null,
      trumpSuit: this.trumpSuit,
      trumpCard: this.variant === 'shakha' ? this.trumpCard : null,
      initialPlacement: this.initialPlacement,
      trumpHasChanged: this.trumpHasChanged,
      latestTrumpChange: this.latestTrumpChange,
      activeTurnSeat: this.activeTurnSeat,
      maxLeadCount: this.maxLeadCount,
      currentTrick: publicTrick,
      lastResolvedTrick: this.lastResolvedTrick,
      lastCompletedRound: this.lastCompletedRound,
      isMatchOver: this.isMatchOver,
      roomCode: roomMeta.roomCode || null,
      hostSeatIndex: typeof roomMeta.hostSeatIndex === 'number' ? roomMeta.hostSeatIndex : 0,
      turnRemainingMs,
      turnDurationMs: turnRemainingMs !== null ? this.turnDurationMs : null,
      roundIntermissionRemainingMs,
      nextRoundReadySeats: [...this.nextRoundVotes].sort((a, b) => a - b),
      rematchVotes: [...this.rematchVotes].sort((a, b) => a - b),
      rematchRequiredCount: connectedCount
    };
  }
}

// MARK: - Server Factory (Rooms, Matchmaking, Timers, Reconnect, Reactions, Rematch)

function safeName(raw) {
  const clean = String(raw || 'Игрок')
    .replace(/[\u0000-\u001F\u200B-\u200D\uFEFF]/g, '')
    .trim()
    .slice(0, 16);
  return clean.length >= 2 ? clean : 'Игрок';
}

function safeHashEqual(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const ba = Buffer.from(a, 'utf8');
  const bb = Buffer.from(b, 'utf8');
  if (ba.length !== bb.length) return false;
  return crypto.timingSafeEqual(ba, bb);
}

function createKozelServer(options = {}) {
  const turnTimeoutMs = options.turnTimeoutMs ?? DEFAULT_TURN_TIMEOUT_MS;
  const afkTurnTimeoutMs = options.afkTurnTimeoutMs ?? DEFAULT_AFK_TURN_TIMEOUT_MS;
  const roundIntermissionMs = options.roundIntermissionMs ?? DEFAULT_ROUND_INTERMISSION_MS;

  const rooms = new Map(); // roomCode -> Room
  const socketMeta = new Map(); // ws -> { token, roomCode, name }
  const matchmakingQueues = new Map([
    [2, []],
    [3, []],
    [4, []],
    [6, []]
  ]); // mode -> Array<{ token, name, ws }>

  function sendJSON(ws, payload) {
    if (ws && ws.readyState === 1) {
      ws.send(JSON.stringify(payload));
    }
  }

  function generateRoomCode() {
    const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    for (let tries = 0; tries < 50; tries++) {
      let code = 'KZ';
      for (let i = 0; i < 4; i++) code += alphabet[crypto.randomInt(0, alphabet.length)];
      if (!rooms.has(code)) return code;
    }
    return `KZ${crypto.randomInt(1000, 9999)}`;
  }

  function clearRoomTimers(room) {
    if (room.turnTimer) {
      clearTimeout(room.turnTimer);
      room.turnTimer = null;
    }
    if (room.intermissionTimer) {
      clearTimeout(room.intermissionTimer);
      room.intermissionTimer = null;
    }
  }

  function getHostSeatIndex(room) {
    const host = room.players.find((p) => p.token === room.hostToken);
    if (host) return host.seatIndex;
    const sorted = [...room.players].sort((a, b) => a.seatIndex - b.seatIndex);
    if (sorted[0]) {
      room.hostToken = sorted[0].token;
      return sorted[0].seatIndex;
    }
    return 0;
  }

  function findFirstFreeSeat(room, preferredSeat) {
    const occupied = new Set(room.players.map((p) => p.seatIndex));
    if (
      typeof preferredSeat === 'number' &&
      Number.isInteger(preferredSeat) &&
      preferredSeat >= 0 &&
      preferredSeat < room.mode &&
      !occupied.has(preferredSeat)
    ) {
      return preferredSeat;
    }
    for (let s = 0; s < room.mode; s++) {
      if (!occupied.has(s)) return s;
    }
    return -1;
  }

  function findRoomByToken(token) {
    if (!token) return null;
    for (const room of rooms.values()) {
      const player = room.players.find((p) => p.token === token);
      if (player) return { room, player };
    }
    return null;
  }

  function getOpenRoomsList() {
    const list = [];
    for (const room of rooms.values()) {
      if (!room.match) {
        const hostSeat = getHostSeatIndex(room);
        const hostPlayer = room.players.find((p) => p.seatIndex === hostSeat) || room.players[0];
        list.push({
          code: room.code,
          hostName: hostPlayer?.name || 'Хост',
          mode: room.mode,
          variant: room.variant || 'classic',
          joinedCount: room.players.length,
          hasPassword: Boolean(room.passwordHash)
        });
      }
    }
    return list;
  }

  function broadcastRoomListToLobby() {
    const payload = { type: 'roomList', rooms: getOpenRoomsList() };
    for (const [ws, meta] of socketMeta.entries()) {
      if (!meta.roomCode) sendJSON(ws, payload);
    }
  }

  function broadcastQueueStatus(mode) {
    const queue = matchmakingQueues.get(mode);
    if (!queue) return;
    const alive = queue.filter((entry) => entry.ws && entry.ws.readyState === 1);
    matchmakingQueues.set(mode, alive);
    for (const entry of alive) {
      sendJSON(entry.ws, {
        type: 'matchmakingStatus',
        matchmaking: {
          isSearching: true,
          mode,
          queuedCount: alive.length,
          neededCount: mode,
          matchedRoomCode: null
        }
      });
    }
  }

  function removeFromAllQueues(token, notifyWs = null) {
    if (!token) return;
    for (const [mode, queue] of matchmakingQueues.entries()) {
      const next = queue.filter((entry) => entry.token !== token);
      if (next.length !== queue.length) {
        matchmakingQueues.set(mode, next);
        broadcastQueueStatus(mode);
      }
    }
    if (notifyWs) {
      sendJSON(notifyWs, {
        type: 'matchmakingStatus',
        matchmaking: {
          isSearching: false,
          mode: 2,
          queuedCount: 0,
          neededCount: 2,
          matchedRoomCode: null
        }
      });
    }
  }

  function scheduleMatchTimers(room) {
    clearRoomTimers(room);
    const match = room.match;
    if (!match) return;

    if (match.isMatchOver) {
      match.turnDeadlineAt = null;
      match.turnDurationMs = null;
      match.roundIntermissionDeadlineAt = null;
      return;
    }

    if (match.lastCompletedRound) {
      match.turnDeadlineAt = null;
      match.turnDurationMs = null;
      match.roundIntermissionDeadlineAt = Date.now() + roundIntermissionMs;
      room.intermissionTimer = setTimeout(() => {
        room.intermissionTimer = null;
        if (!room.match || !room.match.lastCompletedRound || room.match.isMatchOver) return;
        room.match.startNewRound();
        scheduleMatchTimers(room);
        broadcastRoomState(room);
      }, roundIntermissionMs);
      return;
    }

    const activeSeat = match.activeTurnSeat;
    const activePlayer = match.players[activeSeat];
    const isFastAuto = !activePlayer.isConnected || activePlayer.isAutoPlay || activePlayer.isBot;
    const duration = isFastAuto ? afkTurnTimeoutMs : turnTimeoutMs;

    match.turnDurationMs = duration;
    match.turnDeadlineAt = Date.now() + duration;

    room.turnTimer = setTimeout(() => {
      room.turnTimer = null;
      if (!room.match || room.match.lastCompletedRound || room.match.isMatchOver) return;
      const seat = room.match.activeTurnSeat;
      const pl = room.match.players[seat];
      if (!pl) return;

      pl.consecutiveTimeouts += 1;
      if (!pl.isConnected || pl.consecutiveTimeouts >= 2) {
        pl.isAutoPlay = true;
      }

      try {
        room.match.executeAutoBotTurn();
      } catch (err) {
        console.error('[AUTO-TURN ERROR]', err.message);
      }
      scheduleMatchTimers(room);
      broadcastRoomState(room);
    }, duration);
  }

  function startRoomMatch(room) {
    room.players.sort((a, b) => a.seatIndex - b.seatIndex);
    for (let i = 0; i < room.mode; i++) {
      if (!room.players[i] || room.players[i].seatIndex !== i) {
        room.players[i].seatIndex = i;
      }
    }
    room.match = new KozelServerMatch(
      room.mode,
      room.players.map((p) => ({
        token: p.token,
        name: p.name,
        isConnected: Boolean(p.ws && p.ws.readyState === 1)
      })),
      room.variant || 'classic'
    );
    scheduleMatchTimers(room);
    broadcastRoomState(room);
    broadcastRoomListToLobby();
  }

  function broadcastRoomState(room) {
    room.lastActivity = Date.now();
    const hostSeatIndex = getHostSeatIndex(room);

    if (room.match) {
      for (const p of room.players) {
        if (p.ws && p.ws.readyState === 1) {
          sendJSON(p.ws, {
            type: 'gameSnapshot',
            snapshot: room.match.toPublicSnapshot(p.seatIndex, {
              roomCode: room.code,
              hostSeatIndex
            })
          });
        }
      }
      return;
    }

    const sortedPlayers = [...room.players].sort((a, b) => a.seatIndex - b.seatIndex);
    for (const p of room.players) {
      if (p.ws && p.ws.readyState === 1) {
        sendJSON(p.ws, {
          type: 'lobbyUpdated',
          lobby: {
            roomCode: room.code,
            mode: room.mode,
            variant: room.variant || 'classic',
            hostSeatIndex,
            mySeatIndex: p.seatIndex,
            hasPassword: Boolean(room.passwordHash),
            players: sortedPlayers.map((m) => ({
              id: m.id,
              seatIndex: m.seatIndex,
              name: m.name,
              isHost: m.token === room.hostToken,
              isReady: m.token === room.hostToken ? true : Boolean(m.isReady)
            })),
            isStarted: false
          }
        });
      }
    }
  }

  function detachPlayerFromRoom(ws, explicitLeave) {
    const meta = socketMeta.get(ws);
    if (!meta || !meta.roomCode) return;
    const room = rooms.get(meta.roomCode);
    meta.roomCode = null;
    if (!room) return;

    const idx = room.players.findIndex((p) => p.token === meta.token);
    if (idx < 0) return;
    const player = room.players[idx];

    if (!room.match) {
      // В зале ожидания удаляем игрока и освобождаем его место (остальные места НЕ сдвигаем, чтобы сохранялся выбор напарника!)
      room.players.splice(idx, 1);
      if (room.players.length === 0) {
        clearRoomTimers(room);
        rooms.delete(room.code);
      } else {
        if (room.hostToken === player.token) {
          const nextHost = [...room.players].sort((a, b) => a.seatIndex - b.seatIndex)[0];
          room.hostToken = nextHost.token;
          nextHost.isReady = true;
        }
        broadcastRoomState(room);
      }
      broadcastRoomListToLobby();
      return;
    }

    // Во время активного матча
    player.ws = null;
    const matchPlayer = room.match.players[player.seatIndex];
    if (matchPlayer) {
      matchPlayer.isConnected = false;
      if (explicitLeave) {
        matchPlayer.isAutoPlay = true;
      }
    }
    if (explicitLeave) {
      player.leftExplicitly = true;
      player.token = 'left:' + player.token + ':' + Date.now();
    }

    const anyHumanStillConnected = room.players.some((p) => p.ws && p.ws.readyState === 1);
    if (!anyHumanStillConnected && explicitLeave) {
      clearRoomTimers(room);
      rooms.delete(room.code);
      broadcastRoomListToLobby();
      return;
    }

    // Если сейчас ход отключившегося игрока — ускоряем таймер хода до AFK-интервала, чтобы стол не зависал!
    if (
      room.match &&
      !room.match.lastCompletedRound &&
      !room.match.isMatchOver &&
      room.match.activeTurnSeat === player.seatIndex
    ) {
      scheduleMatchTimers(room);
    }
    broadcastRoomState(room);
  }

  function attachExistingRoomPlayer(room, existingPlayer, ws, rawName, meta) {
    if (existingPlayer.ws && existingPlayer.ws !== ws) {
      const oldMeta = socketMeta.get(existingPlayer.ws);
      if (oldMeta) oldMeta.roomCode = null;
    }
    existingPlayer.ws = ws;
    if (rawName) existingPlayer.name = safeName(rawName);
    meta.roomCode = room.code;

    if (room.match && room.match.players[existingPlayer.seatIndex]) {
      const mp = room.match.players[existingPlayer.seatIndex];
      mp.name = existingPlayer.name;
      mp.isConnected = true;
      mp.isAutoPlay = false;
      mp.consecutiveTimeouts = 0;

      // Если сейчас ход вернувшегося игрока и шёл короткий AFK-таймер — даём полноценный таймер хода
      if (
        !room.match.lastCompletedRound &&
        !room.match.isMatchOver &&
        room.match.activeTurnSeat === existingPlayer.seatIndex
      ) {
        scheduleMatchTimers(room);
      }
    }
    broadcastRoomState(room);
  }

  const httpServer = http.createServer((req, res) => {
    if (req.url === '/health' || req.url === '/') {
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          status: 'ok',
          service: 'kozel-kz-online',
          version: '2.0.0',
          rooms: rooms.size
        })
      );
      return;
    }
    res.writeHead(404);
    res.end('Not Found');
  });

  attachWebSocketUpgrade(httpServer, (ws) => {
    socketMeta.set(ws, { token: null, roomCode: null, name: 'Игрок' });

    ws.on('message', (rawInput) => {
      let msg;
      try {
        const text = typeof rawInput === 'string' ? rawInput : rawInput.toString('utf8');
        msg = JSON.parse(text);
      } catch {
        sendJSON(ws, { type: 'roomError', message: 'Некорректный формат сообщения.' });
        return;
      }

      const meta = socketMeta.get(ws);
      if (!meta) return;

      const token =
        typeof msg.playerToken === 'string' && msg.playerToken.length >= 8
          ? msg.playerToken.slice(0, 64)
          : meta.token;
      if (token) meta.token = token;
      if (msg.playerName) meta.name = safeName(msg.playerName);

      try {
        switch (msg.type) {
          case 'listRooms': {
            sendJSON(ws, { type: 'roomList', rooms: getOpenRoomsList() });
            break;
          }

          case 'resumeSession': {
            if (!token) {
              sendJSON(ws, { type: 'roomList', rooms: getOpenRoomsList() });
              break;
            }
            const found = findRoomByToken(token);
            if (found) {
              attachExistingRoomPlayer(found.room, found.player, ws, msg.playerName, meta);
            } else {
              sendJSON(ws, { type: 'roomList', rooms: getOpenRoomsList() });
            }
            break;
          }

          case 'quickMatch': {
            if (!token) throw new Error('Отсутствует токен игрока.');
            const mode = Number(msg.mode);
            if (![2, 3, 4, 6].includes(mode)) throw new Error('Допустимы режимы на 2, 3, 4 или 6 игроков.');

            removeFromAllQueues(token);
            detachPlayerFromRoom(ws, true);

            const cleanPlayerName = safeName(msg.playerName || meta.name);
            const queue = (matchmakingQueues.get(mode) || []).filter(
              (entry) => entry.ws && entry.ws.readyState === 1 && entry.token !== token
            );
            queue.push({ token, name: cleanPlayerName, ws });
            matchmakingQueues.set(mode, queue);

            if (queue.length >= mode) {
              const matched = queue.splice(0, mode);
              matchmakingQueues.set(mode, queue);
              broadcastQueueStatus(mode);

              const code = generateRoomCode();
              const room = {
                code,
                mode,
                variant: 'classic',
                passwordHash: null,
                hostToken: matched[0].token,
                players: matched.map((m, idx) => ({
                  id: crypto.randomUUID(),
                  seatIndex: idx,
                  token: m.token,
                  name: m.name,
                  isReady: true,
                  lastReactionAt: 0,
                  ws: m.ws
                })),
                match: null,
                turnTimer: null,
                intermissionTimer: null,
                lastActivity: Date.now()
              };
              rooms.set(code, room);

              for (const m of matched) {
                const mMeta = socketMeta.get(m.ws);
                if (mMeta) mMeta.roomCode = code;
                sendJSON(m.ws, {
                  type: 'matchmakingStatus',
                  matchmaking: {
                    isSearching: false,
                    mode,
                    queuedCount: mode,
                    neededCount: mode,
                    matchedRoomCode: code
                  }
                });
              }

              startRoomMatch(room);
            } else {
              broadcastQueueStatus(mode);
            }
            break;
          }

          case 'cancelQuickMatch': {
            removeFromAllQueues(token, ws);
            break;
          }

          case 'createRoom': {
            if (!token) throw new Error('Отсутствует токен игрока.');
            const mode = Number(msg.mode);
            if (![2, 3, 4, 6].includes(mode)) throw new Error('Допустимы режимы на 2, 3, 4 или 6 игроков.');

            removeFromAllQueues(token);
            detachPlayerFromRoom(ws, true);

            const code = generateRoomCode();
            const room = {
              code,
              mode,
              variant: msg.variant === 'shakha' ? 'shakha' : 'classic',
              passwordHash:
                typeof msg.passwordHash === 'string' && msg.passwordHash.length === 64
                  ? msg.passwordHash
                  : null,
              hostToken: token,
              players: [
                {
                  id: crypto.randomUUID(),
                  seatIndex: 0,
                  token,
                  name: safeName(msg.playerName),
                  isReady: true,
                  lastReactionAt: 0,
                  ws
                }
              ],
              match: null,
              turnTimer: null,
              intermissionTimer: null,
              lastActivity: Date.now()
            };
            rooms.set(code, room);
            meta.roomCode = code;
            broadcastRoomState(room);
            broadcastRoomListToLobby();
            break;
          }

          case 'joinRoom': {
            if (!token) throw new Error('Отсутствует токен игрока.');
            const code = String(msg.roomCode || '')
              .toUpperCase()
              .replace(/[^A-Z0-9]/g, '')
              .slice(0, 8);
            const room = rooms.get(code);
            if (!room) throw new Error(`Комната #${code} не найдена.`);

            removeFromAllQueues(token);

            const existing = room.players.find((p) => p.token === token);
            if (existing) {
              attachExistingRoomPlayer(room, existing, ws, msg.playerName, meta);
              break;
            }

            if (room.variant === 'shakha' && msg.supportsShakha !== true) {
              throw new Error('Бұл бөлме «Шаха» түрінде — қосымшаны жаңартыңыз / Комната «Шаха» — обновите приложение.');
            }
            if (room.match) throw new Error('Матч в этой комнате уже идёт.');
            if (room.players.length >= room.mode) throw new Error('Комната уже заполнена.');
            if (room.passwordHash && !safeHashEqual(room.passwordHash, msg.passwordHash)) {
              throw new Error('Неверный пароль комнаты.');
            }

            detachPlayerFromRoom(ws, true);
            const seatIndex = findFirstFreeSeat(room, msg.seatIndex);
            if (seatIndex < 0) throw new Error('Нет свободных мест.');

            room.players.push({
              id: crypto.randomUUID(),
              seatIndex,
              token,
              name: safeName(msg.playerName),
              isReady: true,
              lastReactionAt: 0,
              ws
            });
            meta.roomCode = code;
            broadcastRoomState(room);
            broadcastRoomListToLobby();
            break;
          }

          case 'selectSeat': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || room.match) throw new Error('Выбор места доступен только в зале ожидания.');
            const me = room.players.find((p) => p.token === token);
            if (!me) throw new Error('Вы не в комнате.');

            const targetSeat = Number(msg.seatIndex);
            if (!Number.isInteger(targetSeat) || targetSeat < 0 || targetSeat >= room.mode) {
              throw new Error('Некорректный номер места.');
            }
            if (targetSeat === me.seatIndex) break;

            const occupant = room.players.find((p) => p.seatIndex === targetSeat);
            if (!occupant) {
              me.seatIndex = targetSeat;
              broadcastRoomState(room);
            } else if (room.hostToken === token) {
              // Хост может поменять местами игроков для расстановки команд (2v2 / 2v2v2)
              const prevSeat = me.seatIndex;
              me.seatIndex = targetSeat;
              occupant.seatIndex = prevSeat;
              broadcastRoomState(room);
            } else {
              throw new Error('Это место уже занято.');
            }
            break;
          }

          case 'toggleReady': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || room.match) break;
            const me = room.players.find((p) => p.token === token);
            if (!me || me.token === room.hostToken) break;
            me.isReady = !me.isReady;
            broadcastRoomState(room);
            break;
          }

          case 'leaveRoom': {
            removeFromAllQueues(token);
            detachPlayerFromRoom(ws, true);
            sendJSON(ws, { type: 'roomList', rooms: getOpenRoomsList() });
            break;
          }

          case 'kickSeat': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || room.match) throw new Error('Комната недоступна.');
            if (room.hostToken !== token) throw new Error('Исключать игроков может только хост.');
            const targetSeat = Number(msg.seatIndex);
            const targetArrIdx = room.players.findIndex((p) => p.seatIndex === targetSeat);
            if (targetArrIdx < 0) break;
            if (room.players[targetArrIdx].token === token) break;

            const kicked = room.players.splice(targetArrIdx, 1)[0];
            if (kicked?.ws) {
              const kMeta = socketMeta.get(kicked.ws);
              if (kMeta) kMeta.roomCode = null;
              sendJSON(kicked.ws, {
                type: 'kickedFromRoom',
                message: 'Хост исключил вас из комнаты.'
              });
            }
            broadcastRoomState(room);
            broadcastRoomListToLobby();
            break;
          }

          case 'reportPlayer': {
            console.log(
              `[REPORT] room=${meta.roomCode} by=${token?.slice(0, 8)} seat=${msg.seatIndex} reason=${String(
                msg.reason || ''
              ).slice(0, 80)}`
            );
            break;
          }

          case 'startMatch': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || room.match) throw new Error('Матч нельзя начать.');
            if (room.hostToken !== token) throw new Error('Начать матч может только хост.');
            if (room.players.length !== room.mode) {
              throw new Error(`Нужно ${room.mode} игроков (сейчас ${room.players.length}).`);
            }
            startRoomMatch(room);
            break;
          }

          case 'nextRound': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || !room.match) break;
            const p = room.players.find((x) => x.token === token);
            if (!p) break;

            if (room.match.lastCompletedRound && !room.match.isMatchOver) {
              const mp = room.match.players[p.seatIndex];
              if (mp) {
                mp.isAutoPlay = false;
                mp.consecutiveTimeouts = 0;
              }
              room.match.nextRoundVotes.add(p.seatIndex);

              const activeConnectedHumans = room.match.players.filter(
                (pl) => pl.isConnected && !pl.isAutoPlay && !pl.isBot
              );
              const allVoted = activeConnectedHumans.every((pl) =>
                room.match.nextRoundVotes.has(pl.seatIndex)
              );

              if (allVoted || activeConnectedHumans.length <= 1) {
                room.match.startNewRound();
                scheduleMatchTimers(room);
              }
              broadcastRoomState(room);
            }
            break;
          }

          case 'requestRematch': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || !room.match || !room.match.isMatchOver) break;
            const p = room.players.find((x) => x.token === token);
            if (!p) break;

            const mp = room.match.players[p.seatIndex];
            if (mp) {
              mp.isAutoPlay = false;
              mp.consecutiveTimeouts = 0;
            }
            room.match.rematchVotes.add(p.seatIndex);

            const connectedPlayers = room.match.players.filter((pl) => pl.isConnected);
            const allConnectedVoted =
              connectedPlayers.length > 0 &&
              connectedPlayers.every((pl) => room.match.rematchVotes.has(pl.seatIndex));

            if (allConnectedVoted) {
              startRoomMatch(room);
            } else {
              broadcastRoomState(room);
            }
            break;
          }

          case 'returnToLobby': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || !room.match || !room.match.isMatchOver) break;
            if (room.hostToken !== token) throw new Error('Вернуть стол в лобби может только хост.');

            clearRoomTimers(room);
            room.match = null;
            // Оставляем только подключённых игроков в лобби на их местах
            room.players = room.players.filter((p) => p.ws && p.ws.readyState === 1);
            for (const p of room.players) p.isReady = true;
            if (room.players.length === 0) {
              rooms.delete(room.code);
            } else {
              broadcastRoomState(room);
            }
            broadcastRoomListToLobby();
            break;
          }

          case 'sendReaction': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room) break;
            const p = room.players.find((x) => x.token === token);
            if (!p) break;

            const reactionKey = String(msg.reactionKey || '');
            if (!ALLOWED_REACTIONS.has(reactionKey)) break;

            const now = Date.now();
            if (now - (p.lastReactionAt || 0) < REACTION_COOLDOWN_MS) break;
            p.lastReactionAt = now;

            const payload = {
              type: 'playerReaction',
              reaction: {
                id: crypto.randomUUID(),
                seatIndex: p.seatIndex,
                playerName: p.name,
                reactionKey
              }
            };
            for (const member of room.players) {
              if (member.ws && member.ws.readyState === 1) {
                sendJSON(member.ws, payload);
              }
            }
            break;
          }

          case 'gameMoveLead': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || !room.match) throw new Error('Активный матч не найден.');
            const p = room.players.find((x) => x.token === token);
            if (!p) throw new Error('Вы не участник этой партии.');

            const mp = room.match.players[p.seatIndex];
            if (mp) {
              mp.isAutoPlay = false;
              mp.consecutiveTimeouts = 0;
            }
            room.match.playLead(p.seatIndex, msg.cards);
            scheduleMatchTimers(room);
            broadcastRoomState(room);
            break;
          }

          case 'gameMoveResponse': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || !room.match) throw new Error('Активный матч не найден.');
            const p = room.players.find((x) => x.token === token);
            if (!p) throw new Error('Вы не участник этой партии.');

            const mp = room.match.players[p.seatIndex];
            if (mp) {
              mp.isAutoPlay = false;
              mp.consecutiveTimeouts = 0;
            }
            room.match.playResponse(p.seatIndex, msg.cards, Boolean(msg.intendToBeat));
            scheduleMatchTimers(room);
            broadcastRoomState(room);
            break;
          }

          case 'gameMovePass': {
            const room = meta.roomCode ? rooms.get(meta.roomCode) : null;
            if (!room || !room.match) throw new Error('Активный матч не найден.');
            const p = room.players.find((x) => x.token === token);
            if (!p) throw new Error('Вы не участник этой партии.');

            const mp = room.match.players[p.seatIndex];
            if (mp) {
              mp.isAutoPlay = false;
              mp.consecutiveTimeouts = 0;
            }
            room.match.passRebeat(p.seatIndex);
            scheduleMatchTimers(room);
            broadcastRoomState(room);
            break;
          }

          default:
            break;
        }
      } catch (err) {
        sendJSON(ws, { type: 'roomError', message: err.message || 'Ошибка сервера.' });
      }
    });

    ws.on('close', () => {
      const meta = socketMeta.get(ws);
      if (meta?.token) {
        removeFromAllQueues(meta.token);
      }
      detachPlayerFromRoom(ws, false);
      socketMeta.delete(ws);
    });
  });

  // Очистка заброшенных комнат каждые 5 минут
  const cleanupInterval = setInterval(() => {
    const now = Date.now();
    let removed = false;
    for (const [code, room] of rooms.entries()) {
      if (now - room.lastActivity > ROOM_IDLE_TTL_MS) {
        clearRoomTimers(room);
        rooms.delete(code);
        removed = true;
      }
    }
    if (removed) broadcastRoomListToLobby();
  }, 5 * 60 * 1000);
  cleanupInterval.unref();

  function closeAll() {
    clearInterval(cleanupInterval);
    for (const room of rooms.values()) {
      clearRoomTimers(room);
    }
    rooms.clear();
    if (!httpServer.listening) return Promise.resolve();
    return new Promise((resolve) => httpServer.close(() => resolve()));
  }

  return { httpServer, rooms, matchmakingQueues, closeAll };
}

if (require.main === module) {
  const { httpServer } = createKozelServer();
  httpServer.listen(DEFAULT_PORT, () => {
    console.log(`Kozel KZ Online WebSocket Server v2.0 listening on port ${DEFAULT_PORT} (/ws, /health)`);
  });
}

module.exports = {
  createKozelServer,
  KozelServerMatch,
  chooseSmartBotMove,
  canBeat,
  isShakhaCard
};
