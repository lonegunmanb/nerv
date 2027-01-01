import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import App from '../App.vue'
import ShadowPanel from '../components/ShadowPanel.vue'
import { authState, switchViewpoint } from '../api/client'
import { router } from '../router'

const unitID = 'shadow-unit'
const primaryJudge = 'judge.typesafe_choice.triage'
const shadowJudge = 'judge.typesafe_choice.shadow_a'
const otherShadowJudge = 'judge.typesafe_choice.shadow_b'
const fixedTime = '2026-01-02T03:04:05Z'

function summary(shadow_judge = shadowJudge, overrides: Record<string, unknown> = {}) {
  return {
    unit_id: unitID,
    shadow_judge,
    total_compared: 4,
    agreed_count: 3,
    disagreed_count: 1,
    agreement_rate: 0.75,
    total_primary_latency_ms: 400,
    total_shadow_latency_ms: 500,
    avg_primary_latency_ms: 100,
    avg_shadow_latency_ms: 125,
    total_shadow_cost_usd: 0.0123,
    diffs: [],
    ...overrides,
  }
}

function diff(overrides: Record<string, unknown> = {}) {
  return {
    unit_id: unitID,
    shadow_judge: shadowJudge,
    primary_judge: primaryJudge,
    resource_key: 'issue#42',
    event_id: 'evt-42',
    agreed: false,
    primary_outcome: 'answered',
    shadow_outcome: 'answered',
    primary_summary: 'class:bug',
    shadow_summary: 'class:question',
    primary_latency_ms: 100,
    shadow_latency_ms: 125,
    shadow_cost_usd: 0.003,
    observed_at: fixedTime,
    ...overrides,
  }
}

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function notFound() {
  return json({ error: { code: 'not_found', message: 'resource not found' } }, 404)
}

function stubWire(options: {
  summaries?: unknown[]
  summaryStatus?: number
  diffs?: unknown[]
  diffStatus?: number
  topologyNodes?: unknown[]
  topologyEdges?: unknown[]
} = {}) {
  const requests: URL[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
    const url = new URL(req.url)
    requests.push(url)
    if (url.pathname === '/api/v1/whoami') {
      return json({
        principal: { type: 'user', id: 'local-dev-owner', is_local_dev_owner: true },
        dev_mode: true,
        allow_viewpoint_switch: true,
        db_driver: 'sqlite',
      })
    }
    if (url.pathname === '/api/v1/directories') {
      return json({
        directories: [{
          path: '/ops', visibility: 'public', effective_visibility: 'public', vault_fence: false,
          can_operate: true, can_govern: true, active_unit_count: 1,
        }],
        archived_unit_count: 0,
      })
    }
    if (url.pathname === '/api/v1/directories/detail') {
      return json({
        path: '/ops', visibility: 'public', effective_visibility: 'public', vault_fence: false,
        can_operate: true, can_govern: true, active_unit_count: 1, can_read: true,
        effective_role: 'owner',
        units: [{
          unit_id: unitID, plan_revision: 'rev-shadow-1', source_path: 'shadow/shadow-unit.nerv.hcl',
          status: 'ACTIVE', authz_epoch: 3, created_at: fixedTime, updated_at: fixedTime, dir_path: '/ops',
        }],
      })
    }
    if (url.pathname === `/api/v1/units/${unitID}/topology`) {
      const defaultNodes = [
        { address: 'signal.fixture.status', kind: 'signal', col: 0, in_flight_count: 1 },
        { address: primaryJudge, kind: 'judge', col: 2, in_flight_count: 1 },
        { address: shadowJudge, kind: 'judge', col: 2, in_flight_count: 1 },
      ]
      const defaultEdges = [{ from: 'signal.fixture.status', to: primaryJudge, edge_kind: 'event' }]
      return json({
        mode: 'aggregated',
        plan_revision: 'rev-shadow-1',
        nodes: options.topologyNodes ?? defaultNodes,
        edges: options.topologyEdges ?? defaultEdges,
        instances: [],
        source_files: [],
      })
    }
    if (url.pathname === '/api/v1/shadow/summary') {
      if (options.summaryStatus && options.summaryStatus >= 400) return json({ error: { code: 'not_found' } }, options.summaryStatus)
      return json(options.summaries ?? [summary()])
    }
    if (url.pathname === '/api/v1/shadow/diffs') {
      if (options.diffStatus && options.diffStatus >= 400) return json({ error: { code: 'not_found' } }, options.diffStatus)
      return json(options.diffs ?? [diff()])
    }
    return notFound()
  }))
  return requests
}

function stubIdentitySwitchWire() {
  const requests: { pathname: string; actAs: string; search: URLSearchParams }[] = []
  let holdOwnerSummary = false
  let ownerSummaryHeld = false
  let releaseHeld: (() => void) | null = null
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
    const url = new URL(req.url)
    const actAs = req.headers.get('X-Nerv-Act-As-ID') ?? ''
    const viewer = actAs === 'viewer'
    requests.push({ pathname: url.pathname, actAs, search: new URLSearchParams(url.searchParams) })
    if (url.pathname === '/api/v1/whoami') {
      return json(viewer
        ? {
            principal: { type: 'user', id: 'viewer', is_local_dev_owner: false },
            dev_mode: true,
            allow_viewpoint_switch: true,
            db_driver: 'sqlite',
          }
        : {
            principal: { type: 'user', id: 'local-dev-owner', is_local_dev_owner: true },
            dev_mode: true,
            allow_viewpoint_switch: true,
            db_driver: 'sqlite',
          })
    }
    if (url.pathname === '/api/v1/directories') {
      return json({
        directories: [{
          path: '/ops', visibility: 'public', effective_visibility: 'public', vault_fence: false,
          can_operate: !viewer, can_govern: !viewer, active_unit_count: 1,
        }],
        archived_unit_count: 0,
      })
    }
    if (url.pathname === '/api/v1/directories/detail') {
      return json({
        path: '/ops', visibility: 'public', effective_visibility: 'public', vault_fence: false,
        can_operate: !viewer, can_govern: !viewer, active_unit_count: 1, can_read: true,
        effective_role: viewer ? 'viewer' : 'owner',
        units: [{
          unit_id: unitID, plan_revision: 'rev-shadow-1', source_path: 'shadow/shadow-unit.nerv.hcl',
          status: 'ACTIVE', authz_epoch: 3, created_at: fixedTime, updated_at: fixedTime, dir_path: '/ops',
        }],
      })
    }
    if (url.pathname === `/api/v1/units/${unitID}/topology`) {
      return json({
        mode: 'aggregated',
        plan_revision: 'rev-shadow-1',
        nodes: [
          { address: 'signal.fixture.status', kind: 'signal', col: 0, in_flight_count: 1 },
          { address: primaryJudge, kind: 'judge', col: 2, in_flight_count: 1 },
          { address: shadowJudge, kind: 'judge', col: 2, in_flight_count: 1 },
        ],
        edges: [
          { from: 'signal.fixture.status', to: primaryJudge, edge_kind: 'event' },
          { from: 'signal.fixture.status', to: shadowJudge, edge_kind: 'event' },
        ],
        instances: [],
        source_files: [],
      })
    }
    if (url.pathname === '/api/v1/shadow/summary') {
      if (viewer) return notFound()
      if (holdOwnerSummary) {
        ownerSummaryHeld = true
        await new Promise<void>(resolve => { releaseHeld = resolve })
        return json([summary()])
      }
      return json([summary()])
    }
    if (url.pathname === '/api/v1/shadow/diffs') {
      if (viewer) return notFound()
      return json([diff()])
    }
    return notFound()
  }))
  return {
    requests,
    holdNextOwnerSummary() { holdOwnerSummary = true },
    async waitForHeldOwnerSummary() {
      await vi.waitFor(() => { expect(ownerSummaryHeld).toBe(true) })
    },
    releaseHeldOwnerSummary() {
      holdOwnerSummary = false
      releaseHeld?.()
      releaseHeld = null
    },
  }
}

class SilentSocket {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSED = 3
  readyState = SilentSocket.OPEN
  onopen: ((event: Event) => void) | null = null
  onclose: ((event: CloseEvent) => void) | null = null
  onmessage: ((event: MessageEvent) => void) | null = null
  close() { this.readyState = SilentSocket.CLOSED }
}

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.unstubAllGlobals()
  Object.assign(authState, { mode: 'dev_owner', actAsType: 'user', actAsID: '', bearerToken: '', whoami: null })
  window.localStorage?.removeItem('nerv.bearerToken')
})

describe('ShadowPanel', () => {
  it('renders agreement rate, latency and cost comparisons, and diff rows', async () => {
    const requests = stubWire()
    const wrapper = mount(ShadowPanel, {
      props: { unitId: unitID, selectedJudge: shadowJudge },
    })
    await flushPromises()

    expect(wrapper.find('[data-testid="shadow-panel"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="shadow-agreement"]').text()).toBe('75.0%')
    expect(wrapper.get('[data-testid="shadow-primary-avg"]').text()).toBe('100ms')
    expect(wrapper.get('[data-testid="shadow-shadow-avg"]').text()).toBe('125ms')
    expect(wrapper.get('[data-testid="shadow-latency-delta"]').text()).toBe('+25ms')
    expect(wrapper.get('[data-testid="shadow-cost"]').text()).toBe('$0.0123')
    expect(wrapper.get('[data-testid="shadow-summary"]').attributes('data-shadow-judge')).toBe(shadowJudge)

    const row = wrapper.get('[data-testid="shadow-diff-row"]')
    expect(row.attributes('data-agreed')).toBe('false')
    expect(row.text()).toContain('evt-42')
    expect(row.text()).toContain('class:bug')
    expect(row.text()).toContain('class:question')
    expect(row.text()).toContain('+25ms')
    expect(row.text()).toContain('分歧')
    expect(wrapper.emitted('active')?.at(-1)).toEqual([true])

    const summaryRequest = requests.find(url => url.pathname === '/api/v1/shadow/summary')!
    expect(summaryRequest.searchParams.get('unit_id')).toBe(unitID)
    const diffRequest = requests.find(url => url.pathname === '/api/v1/shadow/diffs')!
    expect(diffRequest.searchParams.get('unit_id')).toBe(unitID)
    expect(diffRequest.searchParams.get('shadow_judge')).toBe(shadowJudge)
    expect(diffRequest.searchParams.get('limit')).toBe('50')
  })

  it('matches the selected shadow judge and requests its diffs', async () => {
    const requests = stubWire({
      summaries: [summary(shadowJudge), summary(otherShadowJudge, { total_compared: 2, agreed_count: 1, disagreed_count: 1 })],
      diffs: [diff({ shadow_judge: otherShadowJudge, event_id: 'evt-other' })],
    })
    const wrapper = mount(ShadowPanel, {
      props: { unitId: unitID, selectedJudge: otherShadowJudge },
    })
    await flushPromises()

    const cards = wrapper.findAll('[data-testid="shadow-summary"]')
    expect(cards).toHaveLength(2)
    expect(cards[1].attributes('data-active')).toBe('true')
    expect(cards[1].text()).toContain('50.0%')
    expect(wrapper.get('[data-testid="shadow-diff-row"]').text()).toContain('evt-other')
    const diffRequest = requests.find(url => url.pathname === '/api/v1/shadow/diffs')!
    expect(diffRequest.searchParams.get('shadow_judge')).toBe(otherShadowJudge)
  })

  it('shows an empty state for a selected judge with no summaries', async () => {
    stubWire({ summaries: [] })
    const wrapper = mount(ShadowPanel, {
      props: { unitId: unitID, selectedJudge: shadowJudge },
    })
    await flushPromises()

    expect(wrapper.find('[data-testid="shadow-panel"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="shadow-empty"]').text()).toContain('暂无影子对账数据')
    expect(wrapper.emitted('active')?.at(-1)).toEqual([true])
  })

  it('renders nothing and emits inactive when no judge is selected and no summaries exist', async () => {
    stubWire({ summaries: [] })
    const wrapper = mount(ShadowPanel, {
      props: { unitId: unitID },
    })
    await flushPromises()

    expect(wrapper.find('[data-testid="shadow-panel"]').exists()).toBe(false)
    expect(wrapper.emitted('active')?.at(-1)).toEqual([false])
  })

  it('degrades cleanly on a summary 404', async () => {
    stubWire({ summaryStatus: 404 })
    const wrapper = mount(ShadowPanel, {
      props: { unitId: unitID, selectedJudge: shadowJudge },
    })
    await flushPromises()

    expect(wrapper.find('[data-testid="shadow-panel"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="shadow-degraded"]').text()).toContain('404')
    expect(wrapper.find('[data-testid="shadow-diff-row"]').exists()).toBe(false)
  })

  it('keeps summary metrics when only the diffs endpoint is unavailable', async () => {
    stubWire({ diffStatus: 404 })
    const wrapper = mount(ShadowPanel, {
      props: { unitId: unitID, selectedJudge: shadowJudge },
    })
    await flushPromises()

    expect(wrapper.get('[data-testid="shadow-agreement"]').text()).toBe('75.0%')
    expect(wrapper.get('[data-testid="shadow-diffs-degraded"]').text()).toContain('已降级')
  })
})

describe('TopologyView shadow mounting', () => {
  async function openTopology(waitNodeID = shadowJudge) {
    vi.stubGlobal('WebSocket', SilentSocket)
    await router.replace({ path: '/topology', query: { unit: unitID } })
    const app = mount(App, { global: { plugins: [router] }, attachTo: document.body })
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.find(`svg g[data-node-id="${waitNodeID}"]`).exists()).toBe(true)
    })
    return app
  }

  it('shows the panel in the fixed inspector when shadow reconciliation exists', async () => {
    stubWire()
    const app = await openTopology()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="shadow-panel"]').exists()).toBe(true)
    })
    expect(app.get('[data-testid="shadow-panel"]').text()).toContain('影子双跑对账')
    expect(app.get('[data-testid="shadow-diff-row"]').text()).toContain('evt-42')
  })

  it('shows an empty panel for a selected judge and no panel for unrelated units without shadows', async () => {
    stubWire({ summaries: [] })
    const app = await openTopology()
    expect(app.find('[data-testid="shadow-panel"]').exists()).toBe(false)
    await app.get(`svg g[data-node-id="${shadowJudge}"]`).trigger('click')
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="shadow-empty"]').exists()).toBe(true)
    })
    expect(app.get('[data-testid="inspector"]').text()).toContain('暂无影子对账数据')
  })

  it('derives selectable judge nodes from edge endpoints when the topology omits judges', async () => {
    stubWire({
      summaries: [],
      topologyNodes: [
        { address: 'signal.fixture.status', kind: 'signal', col: 0, in_flight_count: 1 },
      ],
      topologyEdges: [
        { from: 'signal.fixture.status', to: primaryJudge, edge_kind: 'event' },
        { from: 'signal.fixture.status', to: shadowJudge, edge_kind: 'event' },
      ],
    })
    const app = await openTopology()
    expect(app.find('[data-testid="shadow-panel"]').exists()).toBe(false)
    await app.get(`svg g[data-node-id="${shadowJudge}"]`).trigger('click')
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="shadow-empty"]').exists()).toBe(true)
    })
    expect(app.get('[data-testid="inspector"]').text()).toContain('暂无影子对账数据')
  })

  it('selects a second edge-derived shadow judge and shows only its filtered diffs', async () => {
    const requests = stubWire({
      summaries: [
        summary(shadowJudge),
        summary(otherShadowJudge, { total_compared: 2, agreed_count: 1, disagreed_count: 1 }),
      ],
      diffs: [diff({ shadow_judge: otherShadowJudge, event_id: 'evt-second' })],
      topologyNodes: [
        { address: 'signal.fixture.status', kind: 'signal', col: 0, in_flight_count: 1 },
      ],
      topologyEdges: [
        { from: 'signal.fixture.status', to: primaryJudge, edge_kind: 'event' },
        { from: 'signal.fixture.status', to: shadowJudge, edge_kind: 'event' },
        { from: 'signal.fixture.status', to: otherShadowJudge, edge_kind: 'event' },
      ],
    })
    const app = await openTopology()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="shadow-panel"]').exists()).toBe(true)
    })
    await app.get(`svg g[data-node-id="${otherShadowJudge}"]`).trigger('click')
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.get('[data-testid="shadow-diff-row"]').text()).toContain('evt-second')
    })
    const cards = app.findAll('[data-testid="shadow-summary"]')
    expect(cards).toHaveLength(2)
    expect(cards[1].attributes('data-active')).toBe('true')
    const filtered = requests.filter(url => (
      url.pathname === '/api/v1/shadow/diffs'
      && url.searchParams.get('shadow_judge') === otherShadowJudge
    ))
    expect(filtered.length).toBeGreaterThan(0)
  })

  it('preserves explicit judge nodes without duplicating edge endpoints', async () => {
    stubWire({
      summaries: [],
      topologyNodes: [
        { address: 'signal.fixture.status', kind: 'signal', col: 0, in_flight_count: 1 },
        { address: primaryJudge, kind: 'judge', col: 2, in_flight_count: 7 },
        { address: shadowJudge, kind: 'judge', col: 2, in_flight_count: 1 },
      ],
      topologyEdges: [
        { from: 'signal.fixture.status', to: primaryJudge, edge_kind: 'event' },
        { from: 'signal.fixture.status', to: shadowJudge, edge_kind: 'event' },
      ],
    })
    const app = await openTopology()
    expect(app.findAll(`svg g[data-node-id="${primaryJudge}"]`)).toHaveLength(1)
    expect(app.findAll(`svg g[data-node-id="${shadowJudge}"]`)).toHaveLength(1)
    expect(app.get(`svg g[data-node-id="${primaryJudge}"]`).text()).toContain('×7')
  })

  it('clears same-unit shadow data across an owner-to-viewer identity change and ignores delayed owner responses', async () => {
    const wire = stubIdentitySwitchWire()
    vi.stubGlobal('WebSocket', SilentSocket)
    await router.replace({ path: '/topology', query: { unit: unitID } })
    const app = mount(App, { global: { plugins: [router] }, attachTo: document.body })
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="shadow-diff-row"]').exists()).toBe(true)
    })
    expect(app.get('[data-testid="shadow-agreement"]').text()).toBe('75.0%')
    expect(app.get('[data-testid="shadow-diff-row"]').text()).toContain('evt-42')

    wire.holdNextOwnerSummary()
    await app.get(`svg g[data-node-id="${primaryJudge}"]`).trigger('click')
    await wire.waitForHeldOwnerSummary()

    await switchViewpoint('user', 'viewer')
    await flushPromises()
    await vi.waitFor(() => {
      expect(wire.requests.some(request => (
        request.pathname === '/api/v1/shadow/summary' && request.actAs === 'viewer'
      ))).toBe(true)
    })

    wire.releaseHeldOwnerSummary()
    await flushPromises()
    await app.get(`svg g[data-node-id="${shadowJudge}"]`).trigger('click')
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="inspector"]').exists()).toBe(true)
    })
    await vi.waitFor(() => {
      expect(app.get('[data-testid="shadow-degraded"]').text()).toContain('404')
    })
    expect(app.find('[data-testid="shadow-summary"]').exists()).toBe(false)
    expect(app.find('[data-testid="shadow-diff-row"]').exists()).toBe(false)
    expect(app.text()).not.toContain('75.0%')
    expect(app.text()).not.toContain('evt-42')
    expect(app.get('[data-testid="inspector"]').text()).not.toContain('75.0%')
    expect(app.get('[data-testid="inspector"]').text()).not.toContain('evt-42')
  })
})
