import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount, type VueWrapper } from '@vue/test-utils'
import App from '../App.vue'
import { authState } from '../api/client'
import { router } from '../router'
import * as geometry from '../topology/layout'
import { computeTopologyLayout as layout, type LayoutEdge, type LayoutNode, type Point, type TopologyLayout } from '../topology/layout'

const kinds = ['signal', 'gate', 'neuron', 'timeout', 'judge', 'task', 'reflex', 'retire'] as const
const columns = [0, 1, 1, 2, 2, 2, 3, 4]
const node = (id: string, kind: typeof kinds[number]): LayoutNode => ({ id, kind, col: columns[kinds.indexOf(kind)] })
const edge = (from: string, to: string, edge_kind = 'event'): LayoutEdge => ({ from, to, edge_kind })
const fan = [edge('beta', 'gate'), edge('zeta', 'gate'), edge('alpha', 'gate')]
const nodes = [node('beta', 'signal'), ...kinds.slice(1).reverse().map(kind => node(kind, kind)),
  node('zeta', 'signal'), node('alpha', 'signal')]
const edges = [...fan, edge('beta', 'reflex'), edge('neuron', 'gate', 'state'),
  edge('reflex', 'gate', 'feedback'), edge('reflex', 'retire', 'retire'), edge('reflex', 'timeout')]
const fixturePositions = new Map<string, Point>([
  ['zeta', { x: 0, y: 0 }], ['alpha', { x: 0, y: 164 }], ['beta', { x: 0, y: 328 }],
  ['neuron', { x: 380, y: 0 }], ['gate', { x: 380, y: 164 }],
  ['judge', { x: 760, y: 0 }], ['task', { x: 760, y: 164 }], ['timeout', { x: 760, y: 328 }],
  ['reflex', { x: 1140, y: 164 }], ['retire', { x: 1520, y: 164 }],
])

function assertBoxes(result: TopologyLayout, input: readonly LayoutNode[]) {
  expect([...result.positions.keys()].sort()).toEqual(input.map(n => n.id).sort())
  for (const [i, { id }] of input.entries()) {
    const a = result.positions.get(id)!
    expect(Number.isFinite(a.x) && Number.isFinite(a.y), id).toBe(true)
    for (const { id: other } of input.slice(i + 1)) {
      const b = result.positions.get(other)!
      expect(Math.abs(a.x - b.x) >= 380 || Math.abs(a.y - b.y) >= 164, `${id} / ${other}`).toBe(true)
    }
  }
}

// Clip the full closed segment (including chamfers) against both axes of a node box.
function hitsBox(a: Point, b: Point, box: Point) {
  let enter = 0
  let leave = 1
  for (const [start, delta, low, high] of [
    [a.x, b.x - a.x, box.x, box.x + 160], [a.y, b.y - a.y, box.y, box.y + 76],
  ]) {
    if (delta === 0) {
      if (start < low || start > high) return false
      continue
    }
    const u = (low - start) / delta
    const v = (high - start) / delta
    enter = Math.max(enter, Math.min(u, v))
    leave = Math.min(leave, Math.max(u, v))
  }
  return enter <= leave
}

function segments(points: readonly Point[]) {
  return points.slice(1).map((b, i) => [points[i], b] as const)
}

function assertPolylines(result: TopologyLayout, input: readonly LayoutEdge[]) {
  const key = (e: LayoutEdge) => JSON.stringify([e.from, e.to, e.edge_kind])
  expect(result.edges.map(key).sort()).toEqual(input.map(key).sort())
  for (const line of result.edges) {
    expect(line.points.length, key(line)).toBeGreaterThanOrEqual(2)
    for (const { x, y } of line.points) expect(Number.isFinite(x) && Number.isFinite(y), key(line)).toBe(true)
    for (const [a, b] of segments(line.points)) {
      const dx = Math.abs(a.x - b.x), dy = Math.abs(a.y - b.y)
      expect(dx === 0 || dy === 0 || (dx === 8 && dy === 8), key(line)).toBe(true)
      for (const [id, box] of result.positions) {
        if (id !== line.from && id !== line.to) expect(hitsBox(a, b, box), `${key(line)} hits ${id}`).toBe(false)
      }
    }
  }
}

const isChamfer = ([a, b]: readonly [Point, Point]) => Math.abs(a.x - b.x) === 8 && Math.abs(a.y - b.y) === 8

function route(result: TopologyLayout, from: string, to: string) {
  return result.edges.find(line => line.from === from && line.to === to)!.points
}

function segmentsIntersect(a: Point, b: Point, c: Point, d: Point) {
  const orient = (p: Point, q: Point, r: Point) => (q.x - p.x) * (r.y - p.y) - (q.y - p.y) * (r.x - p.x)
  const intervalsOverlap = (x: number, y: number, u: number, v: number) =>
    Math.max(Math.min(x, y), Math.min(u, v)) <= Math.min(Math.max(x, y), Math.max(u, v))
  return intervalsOverlap(a.x, b.x, c.x, d.x) && intervalsOverlap(a.y, b.y, c.y, d.y) &&
    orient(a, b, c) * orient(a, b, d) <= 0 && orient(c, d, a) * orient(c, d, b) <= 0
}

// Probe 1: Independent geometry oracles, scrambled gates, occupied/empty corridors, deletion and frozen slots.
// Probe 2: Production router, multi-file readonly HCL, PR X-Ray, WS refresh and 404 viewpoint recovery.
// Probe 3: Local status tabs, human guidance, fail-closed permissions, and exact triage wire writes.
// Probe 4: Server cooldown, principal isolation and durable archive are exercised by the Step 4 CLI test.
// Probe 5: SPA hosting and live WS teardown are exercised by the Step 4 CLI test.
describe('Slice 044 topology and actions / Adversarial', () => {
  it('exports the design geometry constants', () => {
    expect(geometry).toMatchObject({ NODE_W: 160, NODE_H: 76, COL_GAP: 220, COL_STRIDE: 380,
      ROW_GAP: 88, ROW_STRIDE: 164, CORRIDOR_MARGIN: 36, BUS_LANE_GAP: 24, CHAMFER: 8, GATE_PORT_GAP: 14 })
  })

  // PENDING_IMPL: node placement and deterministic Sugiyama ordering.
  it.skip('uses all five semantic columns, full box gaps and input-order-independent placement', () => {
    const input = [...nodes, node('no-input-b', 'neuron'), node('no-input-a', 'neuron')]
    const result = layout(input, edges)
    assertBoxes(result, input)
    for (const n of input) expect(result.positions.get(n.id)?.x).toBe(n.col * 380)
    expect(result.positions.get('no-input-a')!.y).toBeLessThan(result.positions.get('no-input-b')!.y)
    expect(layout(input.slice().reverse(), edges.slice().reverse()).positions).toEqual(result.positions)
  })

  // PENDING_IMPL: occupied and empty corridors, same-column routing, ordered gate ports and feedback lanes.
  it.skip('routes around full boxes with ordered gate entrances and independent bottom lanes', () => {
    const result = layout(nodes, edges, fixturePositions)
    assertBoxes(result, nodes)
    assertPolylines(result, edges)
    const gate = result.positions.get('gate')!
    const inputs = ['zeta', 'alpha', 'beta'].map(id => route(result, id, 'gate'))
    const ports = inputs.map(points => points.at(-1)!)
    const [top, middle, bottom] = ports
    for (const [i, points] of inputs.entries()) {
      const start = points[0], end = ports[i]
      const source = fixturePositions.get(['zeta', 'alpha', 'beta'][i])!
      expect(start.x).toBeGreaterThan(source.x)
      expect(start.x).toBeLessThanOrEqual(source.x + 160)
      expect(end.x).toBe(top.x)
      expect(end.y).toBeGreaterThan(gate.y)
      expect(end.y).toBeLessThan(gate.y + 76)
      expect(points[1].y).toBe(start.y)
      expect(points[1].x).toBeGreaterThan(start.x)
      expect(points.at(-2)!.y).toBe(end.y)
      expect(points.at(-2)!.x).toBeLessThan(end.x)
      // The rendered contour test below pins these boundary coordinates independently.
      expect(points.slice(1).every(p => p.x >= start.x)).toBe(true)
      expect(points.slice(0, -1).every(p => p.x < end.x)).toBe(true)
    }
    expect((top.y + bottom.y) / 2).toBe(middle.y)
    const adjacent = inputs[0]
    expect(adjacent[0].y).not.toBe(adjacent.at(-1)!.y)
    expect(segments(adjacent).some(isChamfer)).toBe(true)
    expect(middle.y - top.y).toBeGreaterThanOrEqual(14)
    expect(bottom.y - middle.y).toBe(middle.y - top.y)
    for (const [i, first] of inputs.entries()) {
      for (const second of inputs.slice(i + 1)) for (const [a, b] of segments(first)) {
        for (const [c, d] of segments(second)) expect(segmentsIntersect(a, b, c, d)).toBe(false)
      }
    }

    const crossRoute = route(result, 'beta', 'reflex')
    const crossColumn = segments(crossRoute)
    const sourceY = crossRoute[0].y, targetY = crossRoute.at(-1)!.y
    expect(sourceY).not.toBe(targetY)
    expect(crossColumn.some(isChamfer)).toBe(true)
    const excursion = (y: number) => Math.abs(sourceY - y) + Math.abs(targetY - y)
    expect(excursion(328 + 76 + 36)).toBeLessThan(excursion(-36))
    expect(crossColumn.some(([a, b]) => a.y === b.y && Math.min(a.x, b.x) <= 380 &&
      Math.max(a.x, b.x) >= 920 && a.y >= 328 + 76 + 36)).toBe(true)
    const sameColumn = segments(route(result, 'neuron', 'gate'))
    expect(sameColumn.some(([a, b]) => a.x === b.x && a.y !== b.y && (a.x <= 344 || a.x >= 576))).toBe(true)

    const base = Math.max(...[...result.positions.values()].map(p => p.y + 76)) + 48
    const lanes = ['gate', 'retire', 'timeout'].map(id => {
      const points = route(result, 'reflex', id)
      const source = result.positions.get('reflex')!, target = result.positions.get(id)!
      expect(points[0].x).toBe(source.x + 80)
      expect(points.at(-1)!.x).toBe(target.x + 80)
      expect(points[0].y).toBeGreaterThan(source.y + 38)
      expect(points[0].y).toBeLessThanOrEqual(source.y + 76)
      expect(points.at(-1)!.y).toBeGreaterThan(target.y + 38)
      expect(points.at(-1)!.y).toBeLessThanOrEqual(target.y + 76)
      expect(points[1].x).toBe(points[0].x)
      expect(points[1].y).toBeGreaterThan(points[0].y)
      expect(points.at(-2)!.x).toBe(points.at(-1)!.x)
      expect(points.at(-2)!.y).toBeGreaterThan(points.at(-1)!.y)
      const horizontal = segments(points).filter(([a, b]) => a.y === b.y && a.x !== b.x)
      expect(horizontal.length).toBeGreaterThan(0)
      for (const [a] of horizontal) expect(a.y).toBeGreaterThanOrEqual(base)
      return horizontal[0][0].y
    }).sort((a, b) => a - b)
    expect(lanes[0]).toBe(base)
    expect(lanes[1] - lanes[0]).toBeGreaterThanOrEqual(24)
    expect(lanes[2] - lanes[1]).toBeGreaterThanOrEqual(24)
  })

  // PENDING_IMPL: empty skipped columns use the standard direct forward route.
  it.skip('keeps cross-column routing finite and direct when the skipped columns are empty', () => {
    const input = [node('only-signal', 'signal'), node('only-reflex', 'reflex')]
    const links = [edge('only-signal', 'only-reflex')]
    const result = layout(input, links)
    assertBoxes(result, input)
    assertPolylines(result, links)
    const points = route(result, 'only-signal', 'only-reflex')
    expect(new Set(points.map(p => p.y)).size).toBe(1)
    expect(points.at(-1)!.x - points[0].x).toBeGreaterThanOrEqual(980)
  })

  // PENDING_IMPL: forward and reverse barycenters reorder aligned lanes rather than just sorting IDs.
  it.skip('aligns inverted pairs in both passes without crossing', () => {
    const input = [node('signal-a', 'signal'), node('signal-z', 'signal'),
      node('gate-a', 'gate'), node('gate-z', 'gate'), node('timeout-a', 'timeout'), node('timeout-z', 'timeout')]
    const links = [edge('signal-a', 'gate-z'), edge('signal-z', 'gate-a'),
      edge('gate-z', 'timeout-a', 'state'), edge('gate-a', 'timeout-z', 'state')]
    const initial = layout(input, links)
    assertBoxes(initial, input)
    assertPolylines(initial, links)
    for (const { from, to } of links) expect(initial.positions.get(from)!.y).toBe(initial.positions.get(to)!.y)
    const anchored = layout(input, links, new Map([['timeout-a', { x: 760, y: 164 }], ['timeout-z', { x: 760, y: 0 }]]))
    assertBoxes(anchored, input)
    expect(anchored.positions.get('gate-a')!.y).toBeLessThan(anchored.positions.get('gate-z')!.y)
    expect(anchored.positions.get('signal-z')!.y).toBeLessThan(anchored.positions.get('signal-a')!.y)
  })

  // PENDING_IMPL: each sweep uses the mean of all neighbors, independent of input order.
  it.skip('orders both sweeps by mean rank when the first or minimum neighbor would reverse the order', () => {
    for (const direction of ['forward', 'reverse'] as const) {
      const forward = direction === 'forward'
      const anchors = Array.from({ length: 4 }, (_, i) => node(`fixed-${i}`, forward ? 'signal' : 'timeout'))
      const input = [...anchors, node('gate-a', 'gate'), node('gate-z', 'gate')]
      const saved = new Map(anchors.map(({ id, col }, rank) => [id, { x: col * 380, y: rank * 164 }]))
      const links = [['fixed-0', 'gate-a'], ['fixed-3', 'gate-a'], ['fixed-1', 'gate-z']].map(([fixed, gateID]) =>
        forward ? edge(fixed, gateID) : edge(gateID, fixed, 'state'))
      for (const reversed of [false, true]) {
        const result = layout(reversed ? input.slice().reverse() : input, reversed ? links.slice().reverse() : links, saved)
        assertBoxes(result, input)
        for (const [id, p] of saved) expect(result.positions.get(id)).toEqual(p)
        // Gate Z has mean 1; gate A has mean 1.5 even though its minimum is 0.
        expect(result.positions.get('gate-z')!.y, `${direction}, reversed=${reversed}`)
          .toBeLessThan(result.positions.get('gate-a')!.y)
      }
    }
  })

  // PENDING_IMPL: preserve off-grid coordinates and reuse only slots freed by deleted IDs.
  it.skip('freezes exactly across refresh and X-Ray and fills the first unoccupied integer slots', () => {
    const first = [node('old-z', 'signal'), node('old-a', 'signal'), node('gate', 'gate')]
    const saved = new Map([
      ['old-z', { x: 0, y: 0 }], ['old-a', { x: 0, y: 328.25 }], ['gate', { x: 380.125, y: 100.5 }],
      ['deleted', { x: 0, y: 164 }],
    ])
    const before = structuredClone(saved)
    const refresh = [node('new-y', 'signal'), ...first, node('new-x', 'signal')]
    const next = layout(refresh, [edge('new-x', 'gate')], saved)
    assertBoxes(next, refresh)
    expect(saved).toEqual(before)
    for (const { id } of first) expect(next.positions.get(id)).toEqual(saved.get(id))
    expect([next.positions.get('new-x')!.y, next.positions.get('new-y')!.y].sort((a, b) => a - b)).toEqual([164, 656])
    const xray = layout(refresh.slice().reverse(), [], next.positions)
    expect(xray.positions).toEqual(next.positions)
  })
})

const dir = '/ops/ci', parentDir = '/ops', vault = '/sec/vault', emptyDir = '/empty'
const publicUnit = 'release-42', siblingUnit = 'release-43', privateUnit = 'vault-only', instance = 'PR #42'
const signal = 'signal.github_pr_state.head', gate = 'gate.ready', reflex = 'reflex.github_merge_pr.merge'
const earlySignal = 'signal.a-new', sharedSignal = 'signal.z-existing', vaultGate = 'gate.vault-only'
const at = '2026-01-01T00:00:00Z'
const api = '/api/v1'
const actions = `${api}/actions`, triage = `${actions}/triage`, dirs = `${api}/directories`
const topology = (id: string) => `${api}/units/${encodeURIComponent(id)}/topology`
const directory = (path: string, can_operate: boolean, active_unit_count: number) => ({
  path, visibility: path === vault ? 'private' : 'public', effective_visibility: path === vault ? 'private' : 'public',
  vault_fence: path === vault, can_operate, can_govern: can_operate, active_unit_count,
})
const unit = (unit_id: string, dir_path: string) => ({
  unit_id, dir_path, plan_revision: 'rev-44', source_path: `active${dir_path}/${unit_id}.nerv.hcl`,
  status: 'ACTIVE', authz_epoch: 7, created_at: at, updated_at: at,
})
const sourceFile = (path: string, content: string) => ({ path, name: path.split('/').at(-1)!, content,
  size_bytes: new TextEncoder().encode(content).length, line_count: content.replace(/\n$/, '').split('\n').length })
const sourceFiles = [
  sourceFile('merge.nerv.hcl', 'gate "ready" {\n  # root-deployment-note\n}\n'),
  sourceFile('module/delivery/merge.nerv.hcl', 'reflex "github_merge_pr" "merge" {\n  # module-only-note <input>\n\n  repo = "acme/nerv"\n}\n'),
]
const privateSource = sourceFile('vault-only.nerv.hcl', '# private-only-source\n')
const xray = {
  resource_key: instance, urgency_rank: 3,
  gate_slots: { filled: 3, total: 4, missing_slots: ['independent-release-approval'] },
  timeout_state: { phase: 'ARMED', remaining_ms: 1_122_000 },
  reflex_state: { phase: 'SUCCEEDED', cooldown_remaining_ms: 252_000, suppressed_cooldown_count: 7, revoked: false },
}
const wireNode = (address: string, kind: string, col: number) => ({ address, kind, col, in_flight_count: 2,
  active_cooldown_count: address === reflex ? 1 : 0, total_suppressed_cooldown: address === reflex ? 7 : 0 })
const wireNodes = [wireNode(signal, 'signal', 0), wireNode(gate, 'gate', 1), wireNode('timeout.sla', 'timeout', 2), wireNode(reflex, 'reflex', 3)]
const chain = [edge(signal, gate), edge(gate, 'timeout.sla', 'state'), edge('timeout.sla', reflex)]
const guidance = { trigger_summary: 'PR #42 的检查通过，系统请求合并到发布分支。',
  block_reason: '远端回执丢失，自动重放可能重复写入。', checklist: ['在远端核查 PR #42 是否合并', '核对发布分支是否仍有审批'] }
const auditReason = 'Maintainer verified the remote merge after the lost receipt'
const traceToken = 'trace-only-evt-42'
const operation = 'op-例/42#exact'
const statuses = ['unknown', 'manual_review', 'reconciling', 'cooldown', 'conflict_aborted', 'succeeded', 'aborted']
// The frozen action JSON does not carry a directory or trace fields. Directory scope is server-side metadata.
const snapshots = statuses.map((status, i) => ({
  unit_id: publicUnit, reflex_addr: reflex, resource_key: i === 0 ? instance : `PR #${43 + i}`,
  operation_id: i === 0 ? operation : `op-${status}`,
  phase: status === 'cooldown' ? 'SUCCEEDED' : status === 'conflict_aborted' ? 'ABORTED' : status.toUpperCase(),
  effective_status: status, attempt: 1, updated_at: at, revoked: i === 1,
  ...(status === 'cooldown' ? { cooldown_remaining_ms: 252_000, suppressed_cooldown_count: 7 } : {}),
  triage_guidance: status === 'succeeded'
    ? { trigger_summary: guidance.trigger_summary, checklist: [`Last manual decision: confirm_succeeded (${auditReason})`] }
    : guidance,
}))
const vaultAction = { ...snapshots[0], unit_id: privateUnit, operation_id: 'op-vault-secret',
  triage_guidance: { ...guidance, trigger_summary: 'vault-only-trigger-summary' } }
const siblingAction = { ...snapshots[0], unit_id: siblingUnit, operation_id: 'op-sibling' }
const orphanAction = { ...snapshots[0], unit_id: 'retired-unlisted-unit', operation_id: 'op-no-directory' }

function json(payload: unknown, status = 200) {
  return new Response(JSON.stringify(payload), { status, headers: { 'Content-Type': 'application/json' } })
}
const notFound = () => json({ error: { code: 'not_found', message: 'resource not found' } }, 404)

class SocketStub {
  static latest: SocketStub | undefined
  readonly readyState = 1
  onmessage?: (event: MessageEvent) => void
  constructor() { SocketStub.latest = this }
  close() {}
  refresh(unitID = publicUnit, path = dir) {
    this.onmessage?.(new MessageEvent('message', { data: JSON.stringify({ seq: 1, kind: 'gate_updated',
      unit_id: unitID, dir_path: path, resource_key: instance, summary: 'PR #42 updated', timestamp: at }) }))
  }
}

interface WireCall { method: string; url: URL; headers: Headers; body: unknown }
const isAgent = (call: WireCall) => call.headers.get('X-Nerv-Act-As-Type') === 'agent' && call.headers.get('X-Nerv-Act-As-ID') === 'bot-1'
function holdResponse(path: string) {
  let release!: () => void
  const wait = new Promise<void>(resolve => { release = resolve })
  return { path, wait, release, received: false }
}

function mockWire(options: { viewer?: boolean; orphan?: boolean; trace?: boolean; freeze?: boolean;
  contour?: boolean; vanishingUnit?: boolean } = {}) {
  const calls: WireCall[] = []
  let pulseRefresh = false
  let siblingGone = false
  let held: ReturnType<typeof holdResponse> | undefined
  Object.assign(authState, { mode: 'dev_owner', whoami: null, bearerToken: '', actAsID: '', actAsType: 'user' })
  window.localStorage?.removeItem('nerv.bearerToken')
  vi.stubGlobal('WebSocket', SocketStub)

  function respond(call: WireCall) {
    const { url } = call
    const query = url.searchParams
    const agent = isAgent(call)
    const canOperate = !agent && !options.viewer
    const visibleDirs = [directory(parentDir, canOperate, 0), directory(dir, canOperate, agent && siblingGone ? 1 : 2), directory(emptyDir, false, 0)]
    if (!agent) visibleDirs.push(directory(vault, canOperate, 1))
    if (call.method === 'POST' && url.pathname === triage) {
      if (!canOperate) return json({ error: { code: 'forbidden' } }, 403)
      return json({ ...snapshots[0], phase: 'SUCCEEDED', effective_status: 'succeeded' })
    }
    if (call.method !== 'GET') return notFound()
    if (url.pathname === `${api}/whoami`) return json({ principal: { type: agent ? 'agent' : 'user',
      id: agent ? 'bot-1' : 'local-dev-owner', is_local_dev_owner: !agent }, dev_mode: true, allow_viewpoint_switch: true, db_driver: 'sqlite' })
    if (url.pathname === `${api}/overview`) return json({ kpis: { active_units: agent ? 2 : 3 }, in_flight: [] })
    if (url.pathname === dirs) return json({ directories: visibleDirs, archived_unit_count: options.orphan ? 1 : 0 })
    if (url.pathname === `${dirs}/detail`) {
      const path = query.get('path')
      const found = visibleDirs.find(d => d.path === path)
      if (!found) return notFound()
      const units = path === dir ? [unit(publicUnit, dir), ...(!(agent && siblingGone) ? [unit(siblingUnit, dir)] : [])]
        : path === vault ? [unit(privateUnit, vault)] : []
      return json({ ...found, can_read: true, effective_role: canOperate ? 'operator' : 'viewer', units })
    }
    const isXray = query.get('instance') === instance
    const mode = isXray ? 'xray' : 'aggregated'
    const instanceData = isXray ? { instances: [], xray } : { instances: [xray] }
    if (url.pathname === topology(privateUnit)) {
      if (agent) return notFound()
      return json({ mode, nodes: [wireNode(vaultGate, 'gate', 1)], edges: [], ...instanceData, source_files: [privateSource] })
    }
    if (url.pathname === topology(siblingUnit)) {
      // This unit was in the directory discovery response, then vanished before the detail request.
      if (agent && options.vanishingUnit) {
        siblingGone = true
        return notFound()
      }
      return json({ mode, ...instanceData, nodes: [wireNode(earlySignal, 'signal', 0), wireNode(sharedSignal, 'signal', 0)],
        edges: [], source_files: [] })
    }
    if (url.pathname === topology(publicUnit)) {
      if (query.has('instance') && !isXray) return notFound()
      const graph = options.contour ? nodes.filter(n => n.kind !== 'neuron').map(n => wireNode(n.id, n.kind, n.col))
        : wireNodes.filter(n => !options.freeze || n.address !== signal)
      if (options.freeze) {
        graph.push(wireNode(sharedSignal, 'signal', 0))
        if (pulseRefresh) graph.push(wireNode(earlySignal, 'signal', 0))
      }
      return json({ mode, ...instanceData, nodes: graph.map(n => ({ ...n, in_flight_count: pulseRefresh ? 5 : 2 })),
        edges: options.contour ? edges.filter(e => e.from !== 'neuron') : options.freeze ? chain.slice(1) : chain, source_files: sourceFiles })
    }
    if (url.pathname === actions) {
      if (query.has('status')) return json({ error: { code: 'invalid_argument' } }, 400)
      const scope = query.get('dir') || '/'
      const unitID = query.get('unit_id')
      if (agent && options.vanishingUnit && unitID === siblingUnit) siblingGone = true
      if (scope !== '/' && !visibleDirs.some(d => d.path === scope)) return notFound()
      const all = [
        ...snapshots.map(a => ({ path: dir, action: options.trace && a.operation_id === operation
          ? { ...a, authz_epoch: 7, causal: { event_id: traceToken } } : a })),
        ...(!(agent && siblingGone) ? [{ path: dir, action: siblingAction }] : []),
        ...(!agent ? [{ path: vault, action: vaultAction }] : []),
        ...(options.orphan ? [{ path: dir, action: orphanAction }] : []),
      ]
      if (unitID && !all.some(({ action }) => action.unit_id === unitID)) return notFound()
      return json(all.filter(({ path, action }) =>
        (scope === '/' || path === scope || path.startsWith(`${scope}/`)) && (!unitID || action.unit_id === unitID))
        .map(({ action }) => action))
    }
    return notFound()
  }

  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
    const call = { method: req.method, url: new URL(req.url), headers: req.headers, body: req.body === null ? undefined : await req.json() }
    calls.push(call)
    const response = respond(call)
    const pending = held
    if (pending && pending.path === call.url.pathname && call.method === 'GET' && !isAgent(call)) {
      held = undefined
      pending.received = true
      // Resolve the already-authorized bytes even if the browser has aborted the fetch.
      await pending.wait
    }
    return response
  }))
  return { calls: (path: string, method = 'GET') => calls.filter(c => c.method === method && c.url.pathname === path),
    refreshGraph: () => { pulseRefresh = true }, holdOwnerRead: (path: string) => (held = holdResponse(path)) }
}

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
  SocketStub.latest = undefined
})

async function open(path: string | { path: string; query: Record<string, string> }) {
  await router.replace(path)
  const app = mount(App, { global: { plugins: [router] }, attachTo: document.body })
  await flushPromises()
  return app
}

const attr = (name: string, value: string) => `[${name}="${CSS.escape(value)}"]`
const opRow = (id: string) => attr('data-operation-id', id)
const nodeGroup = (id: string) => `svg g${attr('data-node-id', id)}`
const fileControl = (file: typeof sourceFiles[number]) => attr('data-source-path', file.path)
const textControl = (scope: VueWrapper | ReturnType<VueWrapper['get']>, selector: string, name: string) => {
  const found = scope.findAll(selector).find(control => control.text().includes(name))
  expect(found, `${selector} containing ${name}`).toBeDefined()
  return found!
}
async function click(app: VueWrapper, selector: string) {
  await app.get(selector).trigger('click')
  await flushPromises()
}
async function selectActionScope(app: VueWrapper, path: string, unitID: string) {
  await app.get('[name="dir"]').setValue(path)
  await flushPromises()
  await app.get('[name="unit_id"]').setValue(unitID)
  await flushPromises()
}
const clearScopeControl = (name: 'dir' | 'unit_id') => `[data-clear-scope="${name}"]`
const decisionLabel = /确认已生效|标记中止|强制单次补发/
const decisionControls = (inspector: ReturnType<VueWrapper['get']>) =>
  inspector.findAll('button').filter(button => decisionLabel.test(button.text()))
const actionIDs = (app: VueWrapper) => app.findAll('[data-operation-id]').map(r => r.attributes('data-operation-id')).sort()
const assertNoVaultAction = (app: VueWrapper, draft: string) => {
  expect(app.find(opRow(vaultAction.operation_id)).exists()).toBe(false)
  expect(document.body.textContent).not.toMatch(/\/sec\/vault|op-vault-secret|vault-only-trigger-summary/)
  expect(document.body.querySelector('[role="dialog"]')).toBeNull()
  const values = [...document.body.querySelectorAll<HTMLInputElement | HTMLTextAreaElement>('input, textarea')].map(el => el.value)
  expect(values).not.toContain(draft)
  expect(values).not.toContain(vaultAction.operation_id)
}

async function switchToAgent(app: VueWrapper) {
  await click(app, '[data-testid="viewpoint-toggle"]')
  await app.get('select[name="act_as_type"]').setValue('agent')
  await app.get('input[name="act_as_id"]').setValue('bot-1')
  await app.get('[data-testid="viewpoint-form"]').trigger('submit')
  await flushPromises()
}
function transforms(app: VueWrapper) {
  const items = app.findAll('svg g[data-node-id]')
  expect(items.length).toBeGreaterThan(0)
  const positions = new Map(items.map(n => {
    const match = n.attributes('transform')?.match(/^translate\(\s*(-?[\d.]+)[\s,]+(-?[\d.]+)\s*\)$/)
    expect(match, `transform for ${n.attributes('data-node-id')}`).toBeTruthy()
    return [n.element.getAttribute('data-node-id')!, { x: Number(match![1]), y: Number(match![2]) }]
  }))
  expect(positions.size).toBe(items.length)
  return positions
}

const unitBranch = (id: string) => `[role="tree"] ${attr('data-unit-id', id)}`
async function expandUnit(app: VueWrapper, id: string, path: string) {
  const branch = app.get(`[role="tree"] ${attr('data-dir-path', path)} ${attr('data-unit-id', id)}`)
  const toggle = textControl(branch, 'button[aria-expanded]', id)
  if (toggle.attributes('aria-expanded') !== 'true') {
    await toggle.trigger('click')
    await flushPromises()
  }
  return branch
}

function assertReadOnlyFile(app: VueWrapper, file: typeof sourceFiles[number]) {
  const tab = textControl(app, '[role="tab"]', 'HCL 源码')
  expect(tab.attributes('aria-selected')).toBe('true')
  const panel = app.findAll('[role="tabpanel"]').find(p => p.isVisible())!
  expect(panel).toBeDefined()
  const code = panel.get('pre code')
  // Use textContent so trimming or collapsing whitespace cannot mask source changes.
  expect(code.element.textContent).toBe(file.content)
  expect(code.findAll('span[class]').some(span => /gate|reflex|root-deployment-note|module-only-note/.test(span.text()))).toBe(true)
  const lineNumbers = panel.findAll('[data-line-number]')
  expect(lineNumbers.map(line => line.text())).toEqual(Array.from({ length: file.line_count }, (_, i) => String(i + 1)))
  expect(lineNumbers.every(line => line.isVisible())).toBe(true)
  expect(panel.text()).toContain(file.path)
  expect(panel.text()).toContain('rev-44')
  expect(textControl(panel, 'button', '复制').isVisible()).toBe(true)
  expect(panel.findAll('input,textarea,[contenteditable="true"], [role="textbox"], form')).toHaveLength(0)
}

const svgPoints = (values: number[]) => Array.from({ length: values.length / 2 }, (_, i) => ({ x: values[2 * i], y: values[2 * i + 1] }))
const numericTokens = (value: string) => (value.match(/-?(?:\d+\.?\d*|\.\d+)/g) ?? []).map(Number)
function renderedEdge(app: VueWrapper, from: string, to: string) {
  const line = app.get(`svg ${attr('data-edge-from', from)}${attr('data-edge-to', to)}`)
  if (line.element.tagName.toLowerCase() === 'polyline') return svgPoints(numericTokens(line.attributes('points') ?? ''))
  const commands = (line.attributes('d') ?? '').match(/[a-z][^a-z]*/gi) ?? []
  const points: Point[] = []
  for (const [command, ...args] of commands) {
    const values = numericTokens(args.join(''))
    if (command === 'M' || command === 'L') points.push(...svgPoints(values))
    else if (command === 'H') points.push(...values.map(x => ({ x, y: points.at(-1)!.y })))
    else if (command === 'V') points.push(...values.map(y => ({ x: points.at(-1)!.x, y })))
    else throw new Error(`Expected an SVG polyline or absolute line commands; got ${command}`)
  }
  expect(points.length).toBeGreaterThanOrEqual(2)
  return points
}

function glyphOutline(app: VueWrapper, positions: ReadonlyMap<string, Point>, nodeID: string, selector = '[data-node-outline]') {
  const shape = app.get(`${nodeGroup(nodeID)} ${selector}`)
  const p = positions.get(nodeID)!
  if (shape.element.tagName.toLowerCase() === 'polygon') {
    return svgPoints(numericTokens(shape.attributes('points') ?? '')).map(v => ({ x: p.x + v.x, y: p.y + v.y }))
  }
  expect(shape.element.tagName.toLowerCase()).toBe('rect')
  const x = p.x + Number(shape.attributes('x') ?? 0), y = p.y + Number(shape.attributes('y') ?? 0)
  const w = Number(shape.attributes('width')), h = Number(shape.attributes('height'))
  expect(w).toBeGreaterThan(0)
  expect(h).toBeGreaterThan(0)
  return [{ x, y }, { x: x + w, y }, { x: x + w, y: y + h }, { x, y: y + h }]
}

// Points are ordered starting at the endpoint being verified. Check the true
// contour, the first leg's external direction, and every later leg for reentry.
function assertContourContact(points: readonly Point[], outline: readonly Point[], side: 'right' | 'left' | 'bottom') {
  const [port, next] = points
  const bounds = segments([...outline, outline[0]])
  expect(bounds.some(([a, b]) =>
    (b.x - a.x) * (port.y - a.y) === (b.y - a.y) * (port.x - a.x) && segmentsIntersect(port, port, a, b))).toBe(true)
  if (side === 'bottom') {
    expect(port.y).toBe(Math.max(...outline.map(p => p.y)))
    expect(next.x).toBe(port.x)
    expect(next.y).toBeGreaterThan(port.y)
  } else {
    const xs = outline.map(p => p.x)
    expect(port.x).toBe(side === 'right' ? Math.max(...xs) : Math.min(...xs))
    expect(next.y).toBe(port.y)
    expect(side === 'right' ? next.x > port.x : next.x < port.x).toBe(true)
    if (side === 'right') expect(points.slice(1).every(p => p.x >= port.x)).toBe(true)
  }
  for (const [a, b] of segments(points.slice(1))) {
    expect(bounds.some(([c, d]) => segmentsIntersect(a, b, c, d))).toBe(false)
  }
}

// Selectors use existing HUD hooks and accessibility roles, plus data keys for graph nodes, source files and action rows.
describe('Slice 044 browser contracts', () => {
  it('loads both routed view components with the real HUD session', async () => {
    const wire = mockWire()
    const app = await open('/topology')
    expect(app.get('main').text()).toContain('反射拓扑')
    await router.push('/actions')
    expect(app.get('main').text()).toContain('动作与裁决')
    expect(wire.calls(`${api}/whoami`)).toHaveLength(1)
  })

  // PENDING_IMPL: routes visibly touch the actual SVG glyph contours, independently of layout boxes.
  it.skip('anchors fan-in and all return routes on the drawn glyphs without going through them', async () => {
    mockWire({ contour: true })
    const app = await open({ path: '/topology', query: { unit: publicUnit } })
    const positions = transforms(app)
    const gateOutline = glyphOutline(app, positions, 'gate')
    const leftX = Math.min(...gateOutline.map(p => p.x))
    const leftYs = gateOutline.filter(p => p.x === leftX).map(p => p.y)
    expect(leftYs).toHaveLength(2)
    const sources = ['zeta', 'alpha', 'beta'].sort((a, b) => positions.get(a)!.y - positions.get(b)!.y)
    const ports = sources.map(id => {
      const line = renderedEdge(app, id, 'gate')
      const terminal = glyphOutline(app, positions, id, '[data-node-output]')
      assertContourContact(line, terminal, 'right')
      expect(line[0].y).toBe((Math.min(...terminal.map(p => p.y)) + Math.max(...terminal.map(p => p.y))) / 2)
      assertContourContact(line.slice().reverse(), gateOutline, 'left')
      return line.at(-1)!
    })
    expect(ports[1].y).toBe((Math.min(...leftYs) + Math.max(...leftYs)) / 2)
    expect(ports[1].y - ports[0].y).toBeGreaterThanOrEqual(14)
    expect(ports[2].y - ports[1].y).toBe(ports[1].y - ports[0].y)
    const cross = renderedEdge(app, 'beta', 'reflex')
    assertContourContact(cross, glyphOutline(app, positions, 'beta', '[data-node-output]'), 'right')
    assertContourContact(cross.slice().reverse(), glyphOutline(app, positions, 'reflex'), 'left')
    for (const id of ['gate', 'retire', 'timeout']) {
      const line = renderedEdge(app, 'reflex', id)
      assertContourContact(line, glyphOutline(app, positions, 'reflex'), 'bottom')
      assertContourContact(line.slice().reverse(), glyphOutline(app, positions, id), 'bottom')
    }
  })

  // PENDING_IMPL: directory tree, source tabs and read-only token rendering with unchanged SVG coordinates.
  it.skip('opens same-named root and module HCL inside the selected unit tree', async () => {
    const wire = mockWire()
    const app = await open({ path: '/topology', query: { unit: publicUnit } })
    expect(wire.calls(dirs).length).toBeGreaterThan(0)
    expect(wire.calls(`${dirs}/detail`).map(c => c.url.searchParams.get('path')).sort()).toEqual([dir, vault])
    expect(wire.calls(topology(publicUnit)).at(-1)?.url.search).toBe('')
    const before = transforms(app)
    expect(textControl(app, '[role="tab"]', 'HCL 源码').text()).toMatch(/2\s*文件/)
    const branch = await expandUnit(app, publicUnit, dir)
    const root = branch.get(fileControl(sourceFiles[0]))
    const moduleBranch = branch.get('[data-module-path="delivery"]')
    expect(moduleBranch.find(fileControl(sourceFiles[0])).exists()).toBe(false)
    expect(app.findAll(fileControl(sourceFiles[0]))).toHaveLength(1)
    expect(root.text()).toContain('merge.nerv.hcl')
    await root.trigger('click')
    await flushPromises()
    assertReadOnlyFile(app, sourceFiles[0])
    const moduleToggle = textControl(moduleBranch, 'button[aria-expanded]', 'delivery')
    if (moduleToggle.attributes('aria-expanded') !== 'true') await moduleToggle.trigger('click')
    const moduleFile = moduleBranch.get(fileControl(sourceFiles[1]))
    expect(app.findAll(fileControl(sourceFiles[1]))).toHaveLength(1)
    expect(moduleFile.text()).toContain('merge.nerv.hcl')
    await moduleFile.trigger('click')
    await flushPromises()
    assertReadOnlyFile(app, sourceFiles[1])
    const graphTab = textControl(app, '[role="tab"]', '反射拓扑图')
    await graphTab.trigger('click')
    expect(graphTab.attributes('aria-selected')).toBe('true')
    expect(transforms(app)).toEqual(before)
  })

  // PENDING_IMPL: a live insert changes a fresh layout; the mounted view must carry positions until the unit changes.
  it.skip('keeps existing SVG coordinates through live insertion, X-Ray and inspector changes, then resets for a new unit', async () => {
    const wire = mockWire({ freeze: true })
    const app = await open({ path: '/topology', query: { unit: publicUnit } })
    const before = transforms(app)
    expect([...before.keys()].sort()).toEqual([sharedSignal, gate, 'timeout.sla', reflex].sort())
    expect(before.get(sharedSignal)).toEqual({ x: 0, y: 0 })
    expect(app.get(nodeGroup(gate)).text()).toMatch(/×\s*2/)
    wire.refreshGraph()
    SocketStub.latest!.refresh()
    await vi.waitFor(() => {
      expect(app.find(nodeGroup(earlySignal)).exists()).toBe(true)
      expect(app.get(nodeGroup(gate)).text()).toMatch(/×\s*5/)
    })
    const after = transforms(app)
    expect(after.size).toBe(before.size + 1)
    for (const [id, position] of before) expect(after.get(id)).toEqual(position)
    expect(after.get(earlySignal)!.x).toBe(before.get(sharedSignal)!.x)
    expect(Math.abs(after.get(earlySignal)!.y - before.get(sharedSignal)!.y)).toBeGreaterThanOrEqual(164)

    await click(app, nodeGroup(gate))
    const inspector = app.get('[data-testid="inspector"]')
    expect(inspector.isVisible()).toBe(true)
    expect(inspector.text()).toContain(instance)
    expect(transforms(app)).toEqual(after)
    await app.get('select[name="instance"]').setValue(instance)
    await flushPromises()
    expect(wire.calls(topology(publicUnit)).at(-1)?.url.searchParams.get('instance')).toBe(instance)
    expect(router.currentRoute.value.query.instance).toBe(instance)
    expect(app.get(nodeGroup(gate)).text()).toMatch(/3\s*\/\s*4/)
    expect(app.get(nodeGroup('timeout.sla')).text()).toMatch(/18m\s*42s|18:42/)
    expect(app.text()).toContain('independent-release-approval')
    const node = app.get(nodeGroup(reflex))
    expect(node.text()).toMatch(/CD\s+04:12/)
    const amber = node.findAll('[stroke-dasharray]').some(stroke => /^#(?:dfb564|9a7838)$/i.test(stroke.attributes('stroke') ?? ''))
    expect(amber).toBe(true)
    expect(transforms(app)).toEqual(after)
    await textControl(app, 'button', '退出透视').trigger('click')
    await flushPromises()
    expect(router.currentRoute.value.query.instance).toBeUndefined()
    expect(app.text()).not.toContain('independent-release-approval')
    expect(transforms(app)).toEqual(after)
    if (!app.findAll('[data-testid="inspector"]').some(p => p.isVisible())) await click(app, nodeGroup(gate))
    expect(transforms(app)).toEqual(after)
    const currentInspector = app.get('[data-testid="inspector"]')
    await currentInspector.get('button[aria-label="关闭检视窗"]').trigger('click')
    await flushPromises()
    expect(app.findAll('[data-testid="inspector"]').some(p => p.isVisible())).toBe(false)
    expect(transforms(app)).toEqual(after)

    await textControl(app.get(unitBranch(siblingUnit)), 'button, a', siblingUnit).trigger('click')
    await flushPromises()
    expect(wire.calls(topology(siblingUnit)).length).toBeGreaterThan(0)
    const switched = transforms(app)
    expect(switched).toEqual(new Map([[earlySignal, { x: 0, y: 0 }], [sharedSignal, { x: 0, y: 164 }]]))
  })

  // PENDING_IMPL: a direct X-Ray link recovers when its public unit vanishes after discovery.
  it.skip('clears the missing topology unit and instance after a post-discovery 404', async () => {
    const wire = mockWire({ vanishingUnit: true })
    const app = await open({ path: '/topology', query: { unit: siblingUnit, instance } })
    expect(wire.calls(topology(siblingUnit)).at(-1)?.url.searchParams.get('instance')).toBe(instance)
    expect(app.find(nodeGroup(sharedSignal)).exists()).toBe(true)
    await switchToAgent(app)
    expect(wire.calls(`${dirs}/detail`).some(c => isAgent(c) && c.url.searchParams.get('path') === dir)).toBe(true)
    expect(wire.calls(topology(siblingUnit)).some(isAgent)).toBe(true)
    expect(wire.calls(topology(publicUnit)).at(-1)?.headers.get('X-Nerv-Act-As-Type')).toBe('agent')
    expect(wire.calls(topology(publicUnit)).at(-1)?.url.searchParams.has('instance')).toBe(false)
    expect(router.currentRoute.value.query.unit).not.toBe(siblingUnit)
    expect(router.currentRoute.value.query.instance).toBeUndefined()
    expect(app.find(nodeGroup(sharedSignal)).exists()).toBe(false)
    expect(app.find(nodeGroup(gate)).exists()).toBe(true)
  })

  // PENDING_IMPL: a late owner topology response is discarded even when transport cancellation loses the race.
  it.skip('removes displayed vault source on a pruned viewpoint switch and ignores an in-flight owner refresh', async () => {
    const wire = mockWire()
    const app = await open({ path: '/topology', query: { unit: privateUnit, instance } })
    const branch = await expandUnit(app, privateUnit, vault)
    await branch.get(fileControl(privateSource)).trigger('click')
    await flushPromises()
    expect(app.get('pre code').element.textContent).toBe(privateSource.content)
    const pending = wire.holdOwnerRead(topology(privateUnit))
    try {
      SocketStub.latest!.refresh(privateUnit, vault)
      await vi.waitFor(() => expect(pending.received).toBe(true))
      await switchToAgent(app)
      expect(app.text()).not.toContain('private-only-source')
      expect(wire.calls(topology(publicUnit)).some(isAgent)).toBe(true)
      expect(router.currentRoute.value.query.unit).not.toBe(privateUnit)
      expect(router.currentRoute.value.query.instance).toBeUndefined()
    } finally {
      pending.release()
    }
    await flushPromises()
    expect(app.find(unitBranch(privateUnit)).exists()).toBe(false)
    expect(app.find(fileControl(privateSource)).exists()).toBe(false)
    expect(app.find(nodeGroup(vaultGate)).exists()).toBe(false)
    expect(app.text()).not.toMatch(/\/sec\/vault|vault-only|private-only-source/)
    const publicBranch = await expandUnit(app, publicUnit, dir)
    await publicBranch.get(fileControl(sourceFiles[0])).trigger('click')
    await flushPromises()
    assertReadOnlyFile(app, sourceFiles[0])
    expect(wire.calls(triage, 'POST')).toHaveLength(0)
  })

  // PENDING_IMPL: grouped tabs and counts are computed from a scope-only actions response.
  it.skip('filters all action groups locally, with exact badge counts and no status query', async () => {
    const wire = mockWire()
    const app = await open('/actions')
    await selectActionScope(app, dir, publicUnit)
    expect(wire.calls(actions).at(-1)?.url.searchParams.get('dir')).toBe(dir)
    expect(wire.calls(actions).at(-1)?.url.searchParams.get('unit_id')).toBe(publicUnit)
    const groups = [
      ['全部', snapshots.map(a => a.operation_id)], ['待人工裁决', [operation, 'op-manual_review']],
      ['对账中', ['op-reconciling']], ['不应期抑制', ['op-cooldown']],
      ['冲突中止', ['op-conflict_aborted']], ['已完成', ['op-succeeded', 'op-aborted']],
    ] as const
    const reads = wire.calls(actions).length
    for (const [label, ids] of groups) {
      const tab = textControl(app, '[role="tab"]', label)
      expect(tab.text()).toMatch(new RegExp(`\\b${ids.length}\\b`))
      await tab.trigger('click')
      await flushPromises()
      expect(app.findAll('[data-operation-id]').map(r => r.attributes('data-operation-id')).sort()).toEqual([...ids].sort())
    }
    await textControl(app, '[role="tab"]', '不应期抑制').trigger('click')
    await click(app, opRow('op-cooldown'))
    const telemetry = app.get('[data-testid="inspector"]').text()
    expect(telemetry).toMatch(/04:12|4m\s*12s/)
    expect(telemetry).toMatch(/抑制[^0-9]*7/)
    expect(wire.calls(actions)).toHaveLength(reads)
    expect(wire.calls(actions).every(c => !c.url.searchParams.has('status'))).toBe(true)
  })

  // PENDING_IMPL: the real clear controls lift one filter at a time and recompute all local group counts.
  it.skip('clears the unit and directory scopes and includes descendant actions in the parent scope', async () => {
    const wire = mockWire()
    const app = await open('/actions')
    const readScope = () => wire.calls(actions).at(-1)!.url.searchParams
    const publicIDs = snapshots.map(a => a.operation_id)
    const inDirectory = [...publicIDs, siblingAction.operation_id]
    await selectActionScope(app, dir, publicUnit)
    expect(readScope().get('dir')).toBe(dir)
    expect(readScope().get('unit_id')).toBe(publicUnit)
    expect(actionIDs(app)).toEqual(publicIDs.sort())

    await click(app, clearScopeControl('unit_id'))
    expect(readScope().get('dir')).toBe(dir)
    expect(readScope().get('unit_id') || '').toBe('')
    expect(actionIDs(app)).toEqual(inDirectory.sort())

    await click(app, clearScopeControl('dir'))
    expect([null, '', '/']).toContain(readScope().get('dir'))
    expect(readScope().get('unit_id') || '').toBe('')
    expect(actionIDs(app)).toEqual([...inDirectory, vaultAction.operation_id].sort())
    for (const [label, count] of [['全部', 9], ['待人工裁决', 4], ['对账中', 1], ['不应期抑制', 1], ['冲突中止', 1], ['已完成', 2]]) {
      expect(textControl(app, '[role="tab"]', String(label)).text()).toMatch(new RegExp(`\\b${count}\\b`))
    }

    await app.get('[name="dir"]').setValue(parentDir)
    await flushPromises()
    expect(readScope().get('dir')).toBe(parentDir)
    expect(readScope().get('unit_id') || '').toBe('')
    expect(actionIDs(app)).toEqual(inDirectory.sort())
    expect(wire.calls(actions).every(c => !c.url.searchParams.has('status'))).toBe(true)
  })

  // PENDING_IMPL: an action scope can 404 after the unit was listed as readable.
  it.skip('recovers from a scoped actions 404 for a public unit that disappeared after discovery', async () => {
    const wire = mockWire({ vanishingUnit: true })
    const app = await open('/actions')
    await selectActionScope(app, dir, siblingUnit)
    expect(actionIDs(app)).toEqual([siblingAction.operation_id])
    await switchToAgent(app)
    const requests = wire.calls(actions).filter(isAgent)
    expect(requests.some(c => c.url.searchParams.get('unit_id') === siblingUnit)).toBe(true)
    const recovered = requests.at(-1)!.url.searchParams
    expect(recovered.get('unit_id') || '').toBe('')
    expect(actionIDs(app)).toEqual(snapshots.map(a => a.operation_id).sort())
  })

  // PENDING_IMPL: changing viewpoint invalidates the selected action and its draft, even with late owner reads.
  it.skip.each(['open draft', 'late scope response'] as const)('clears vault triage on a pruned viewpoint switch (%s)', async scenario => {
    const wire = mockWire()
    const app = await open('/actions')
    await selectActionScope(app, vault, privateUnit)
    await click(app, opRow(vaultAction.operation_id))
    const inspector = app.get('[data-testid="inspector"]')
    expect(inspector.text()).toContain(vaultAction.triage_guidance.trigger_summary)
    await textControl(inspector, 'button', '确认已生效').trigger('click')
    const modal = app.get('[role="dialog"]')
    const draft = 'vault-only confirmation draft'
    await modal.get('[name="confirm_operation_id"]').setValue(vaultAction.operation_id)
    await modal.get('[name="reason"]').setValue(draft)
    expect(modal.get('button[type="submit"]').element.matches(':disabled')).toBe(false)
    const pending = scenario === 'late scope response' ? wire.holdOwnerRead(actions) : undefined
    try {
      if (pending) {
        await click(app, clearScopeControl('unit_id'))
        expect(pending.received).toBe(true)
        expect(wire.calls(actions).at(-1)?.url.searchParams.get('dir')).toBe(vault)
      }
      await switchToAgent(app)
      const recovered = wire.calls(actions).filter(isAgent).at(-1)!.url.searchParams
      expect([null, '', '/']).toContain(recovered.get('dir'))
      expect(recovered.get('unit_id') || '').toBe('')
      assertNoVaultAction(app, draft)
    } finally {
      pending?.release()
    }
    await flushPromises()
    assertNoVaultAction(app, draft)
    await click(app, opRow(operation))
    expect(app.get('[data-testid="inspector"]').text()).toContain(guidance.trigger_summary)
    expect(wire.calls(triage, 'POST')).toHaveLength(0)
  })

  // PENDING_IMPL: use directory/unit discovery for production-shaped actions and fail closed without a mapping.
  it.skip.each([{ viewer: true, id: operation }, { viewer: false, id: orphanAction.operation_id }])(
    'shows guidance but no decisions without permission or a resolvable unit ($id)', async ({ viewer, id }) => {
      const wire = mockWire({ viewer, orphan: !viewer })
      const app = await open('/actions')
      await app.get('[name="dir"]').setValue(dir)
      await flushPromises()
      await click(app, opRow(id))
      const inspector = app.get('[data-testid="inspector"]')
      for (const line of [guidance.trigger_summary, guidance.block_reason, ...guidance.checklist]) {
        expect(inspector.text()).toContain(line)
        expect(inspector.findAll('details').some(details => details.text().includes(line))).toBe(false)
      }
      expect(decisionControls(inspector)).toHaveLength(0)
      expect(wire.calls(triage, 'POST')).toHaveLength(0)
    },
  )

  // PENDING_IMPL: give operators decision criteria and audit history, while gating controls by action phase.
  it.skip('shows distinct decision criteria for UNKNOWN and historical audit for ineligible actions', async () => {
    const wire = mockWire()
    const app = await open('/actions')
    await selectActionScope(app, dir, publicUnit)
    const inspector = () => app.get('[data-testid="inspector"]')
    await click(app, opRow(operation))
    for (const line of [guidance.trigger_summary, guidance.block_reason, ...guidance.checklist]) {
      expect(inspector().text()).toContain(line)
      expect(inspector().findAll('details').some(d => d.text().includes(line))).toBe(false)
    }
    expect(decisionControls(inspector())).toHaveLength(3)
    const criteria = [
      ['确认已生效', /远端.*(?:已经|已完成|已生效|成功|已合并)|remote.*(?:already|took effect|succeeded|completed)/i],
      ['标记中止', /(?:不再|无需|不应|不能|不满足|前提失效)|no longer|preconditions?.*(?:failed|not met)|should not/i],
      ['强制单次补发', /(?:未生效|未执行|未合并|没有发生|未写入)|not (?:applied|executed|taken effect)|no (?:remote effect|write)/i],
    ] as const
    for (const [label, rule] of criteria) {
      const item = inspector().findAll('li, p, [data-decision-guidance]').find(item =>
        item.isVisible() && !item.element.closest('details') && item.text().includes(label) && rule.test(item.text()))
      expect(item, `visible guidance for when to choose ${label}`).toBeDefined()
    }
    await click(app, opRow('op-succeeded'))
    expect(inspector().text()).toContain(auditReason)
    expect(inspector().text()).toMatch(/confirm_succeeded|确认已生效/)
    expect(inspector().findAll('details').some(d => d.text().includes(auditReason))).toBe(false)
    expect(decisionControls(inspector())).toHaveLength(0)
    await click(app, opRow('op-reconciling'))
    expect(decisionControls(inspector())).toHaveLength(0)
    expect(app.find('[role="dialog"]').exists()).toBe(false)
    expect(wire.calls(triage, 'POST')).toHaveLength(0)
  })

  // PENDING_IMPL: when optional technical fields are supplied, expose them only inside folded trace.
  it.skip('keeps supplied trace data exclusively inside the collapsed technical section', async () => {
    mockWire({ trace: true })
    const app = await open('/actions')
    await click(app, opRow(operation))
    const inspector = app.get('[data-testid="inspector"]')
    const trace = inspector.findAll('details').find(d => d.get('summary').text().includes('技术追踪字段'))
    expect(trace).toBeDefined()
    if (!trace) throw new Error('missing technical trace details')
    expect(trace.element.hasAttribute('open')).toBe(false)
    expect(trace.get('summary').text()).not.toContain(traceToken)
    expect(trace.text()).toContain(traceToken)
    const withoutTrace = app.element.cloneNode(true) as Element
    const traceClone = [...withoutTrace.querySelectorAll('[data-testid="inspector"] details')]
      .find(d => d.querySelector('summary')?.textContent?.includes('技术追踪字段'))
    expect(traceClone).toBeDefined()
    traceClone!.remove()
    expect(withoutTrace.textContent).not.toContain(traceToken)
    expect(inspector.text()).toContain(guidance.trigger_summary)
  })

  // PENDING_IMPL: revoked actions cannot force retry, and all decisions require exact ID and a trimmed audit reason.
  it.skip('blocks revoked retry and sends exactly the confirmed decision and audit fields', async () => {
    const wire = mockWire()
    const app = await open('/actions')
    const inspector = () => app.get('[data-testid="inspector"]')
    await selectActionScope(app, dir, publicUnit)
    await click(app, opRow('op-manual_review'))
    const retry = textControl(inspector(), 'button', '强制单次补发')
    expect(retry.element.matches(':disabled')).toBe(true)
    expect(inspector().text()).toContain('已撤权禁止补发')
    await retry.trigger('click')
    expect(app.find('[role="dialog"]').exists()).toBe(false)
    await click(app, opRow(operation))
    await textControl(inspector(), 'button', '确认已生效').trigger('click')
    const modal = app.get('[role="dialog"]')
    const confirm = modal.get('input[name="confirm_operation_id"]')
    const reason = modal.get('[name="reason"]')
    const send = modal.get('button[type="submit"]')
    for (const [id, audit] of [[`${operation} `, '核实远端'], ['wrong-id', '核实远端'], [operation, ' 核实了 ']]) {
      await confirm.setValue(id)
      await reason.setValue(audit)
      expect(send.element.matches(':disabled')).toBe(true)
      await modal.get('form').trigger('submit')
      await flushPromises()
      expect(wire.calls(triage, 'POST')).toHaveLength(0)
    }
    await reason.setValue('核实远端')
    expect(send.element.matches(':disabled')).toBe(false)
    await modal.get('form').trigger('submit')
    await flushPromises()
    const writes = wire.calls(triage, 'POST')
    expect(writes).toHaveLength(1)
    expect(writes[0].headers.get('Content-Type')).toBe('application/json')
    expect(writes[0].body).toEqual({ unit_id: publicUnit, reflex_addr: reflex, resource_key: instance,
      operation_id: operation, confirm_operation_id: operation, decision: 'confirm_succeeded', reason: '核实远端' })
  })

  // PENDING_IMPL: each of the other operator controls maps to its own decision enum.
  it.skip('maps abort and force retry to distinct confirmed wire decisions', async () => {
    for (const [label, decision] of [['标记中止', 'abort'], ['强制单次补发', 'force_retry']]) {
      const wire = mockWire()
      const app = await open('/actions')
      try {
        await click(app, opRow(operation))
        const inspector = app.get('[data-testid="inspector"]')
        await textControl(inspector, 'button', label).trigger('click')
        expect(wire.calls(triage, 'POST')).toHaveLength(0)
        const modal = app.get('[role="dialog"]')
        await modal.get('input[name="confirm_operation_id"]').setValue(operation)
        await modal.get('[name="reason"]').setValue('核实远端')
        await modal.get('form').trigger('submit')
        await flushPromises()
        const writes = wire.calls(triage, 'POST')
        expect(writes).toHaveLength(1)
        expect(writes[0].body).toEqual({ unit_id: publicUnit, reflex_addr: reflex, resource_key: instance,
          operation_id: operation, confirm_operation_id: operation, decision, reason: '核实远端' })
      } finally {
        app.unmount()
      }
    }
  })
})
