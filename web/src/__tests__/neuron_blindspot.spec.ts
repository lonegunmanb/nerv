import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import App from '../App.vue'
import NeuronBlindspotPanel from '../components/NeuronBlindspotPanel.vue'
import { authState, sessionState } from '../api/client'
import { router } from '../router'

enableAutoUnmount(afterEach)

const unitID = 'euv-unit'
const fixedTime = '2026-01-02T03:04:05Z'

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

function snapshot(overrides: Record<string, unknown> = {}) {
  return {
    unit_id: unitID,
    neuron_addr: 'neuron.euv_story_research',
    resource_key: 'china_euv_supply_chain',
    potential: 0.72,
    threshold: 1.0,
    in_cooldown: true,
    suppressed_count: 2,
    revoked: false,
    top_evidence: [
      {
        evidence_key: 'evt-positive-1',
        max_pos: 0.72,
        max_neg: 0,
        anchor_at: fixedTime,
        contribution: 0.72,
        source: 'neuron.euv_story_research:entry',
      },
      {
        evidence_key: 'evt-retraction-2',
        max_pos: 0,
        max_neg: 0.72,
        anchor_at: fixedTime,
        contribution: -0.72,
        source: 'neuron.euv_story_research:entry',
      },
    ],
    updated_at: fixedTime,
    ...overrides,
  }
}

function blindspotSample(overrides: Record<string, unknown> = {}) {
  return {
    signal_id: 'wild-evt-9',
    signal_type: 'wild_signal',
    signal_name: 'noise',
    resource_key: 'wild-key',
    observed_at: fixedTime,
    payload_excerpt: '{"unexpected":"signal"}',
    ...overrides,
  }
}

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

interface RecordedRequest {
  method: string
  pathname: string
  search: URLSearchParams
  body: Record<string, unknown> | null
}

function stubWire(options: {
  snapshots?: unknown[]
  neuronsStatus?: number
  blindspot?: {
    samples?: unknown[]
    seen_count?: number
    dropped_quota_count?: number
  }
  blindspotStatus?: number
  lifecycleStatus?: number
} = {}) {
  const requests: RecordedRequest[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
    const url = new URL(req.url)
    let body: Record<string, unknown> | null = null
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      const text = await req.clone().text()
      if (text) {
        try {
          body = JSON.parse(text) as Record<string, unknown>
        } catch {
          body = null
        }
      }
    }
    requests.push({ method: req.method, pathname: url.pathname, search: url.searchParams, body })
    if (url.pathname === `/api/v1/units/${unitID}/neurons`) {
      if (options.neuronsStatus && options.neuronsStatus >= 400) {
        return json({ error: { code: 'error', message: 'unavailable' } }, options.neuronsStatus)
      }
      return json(options.snapshots ?? [snapshot()])
    }
    if (url.pathname === '/api/v1/blindspot/samples') {
      if (options.blindspotStatus && options.blindspotStatus >= 400) {
        return json({ error: { code: 'forbidden', message: 'forbidden' } }, options.blindspotStatus)
      }
      return json({
        samples: options.blindspot?.samples ?? [blindspotSample()],
        seen_count: options.blindspot?.seen_count ?? 3,
        dropped_quota_count: options.blindspot?.dropped_quota_count ?? 1,
      })
    }
    if (url.pathname === `/api/v1/units/${unitID}/lifecycle` && req.method === 'POST') {
      if (options.lifecycleStatus && options.lifecycleStatus >= 400) {
        return json({ error: { code: 'forbidden', message: 'forbidden' } }, options.lifecycleStatus)
      }
      return json({ unit_id: unitID, action: body?.action ?? 'sleep', status: 'DORMANT', reason: body?.reason ?? '' })
    }
    return json({ error: { code: 'not_found', message: 'resource not found' } }, 404)
  }))
  return requests
}

describe('NeuronBlindspotPanel', () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
    Object.assign(authState, { mode: 'dev_owner', actAsType: 'user', actAsID: '', bearerToken: '', whoami: null })
    window.localStorage?.removeItem('nerv.bearerToken')
    sessionState.epoch = 0
    sessionState.ready = false
  })

  it('renders potential readout, cooldown state, and positive/negative evidence lineage', async () => {
    const requests = stubWire()
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-panel"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.72 / 1.00')
    const snap = wrapper.find('[data-testid="neuron-snapshot"]')
    expect(snap.attributes('data-in-cooldown')).toBe('true')
    expect(wrapper.find('[data-testid="neuron-cooldown-state"]').text()).toBe('COOLDOWN')

    const positive = wrapper.findAll('[data-testid="neuron-positive-evidence-item"]')
    expect(positive).toHaveLength(1)
    expect(positive[0].text()).toContain('evt-positive-1')
    const negative = wrapper.findAll('[data-testid="neuron-negative-evidence-item"]')
    expect(negative).toHaveLength(1)
    expect(negative[0].text()).toContain('evt-retraction-2')
    expect(negative[0].text()).toContain('-0.72')

    const sample = wrapper.find('[data-testid="neuron-blindspot-sample"]')
    expect(sample.exists()).toBe(true)
    expect(sample.text()).toContain('wild-evt-9')
    expect(requests.some(req => req.pathname === '/api/v1/blindspot/samples' && req.search.get('limit') === '50')).toBe(true)
  })

  it('renders a loading state while neuron data is in flight', async () => {
    let resolveNeurons: (response: Response) => void = () => {}
    vi.stubGlobal('fetch', vi.fn((input: string | URL | Request, init?: RequestInit) => {
      const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
      const url = new URL(req.url)
      if (url.pathname === `/api/v1/units/${unitID}/neurons`) {
        return new Promise<Response>(resolve => { resolveNeurons = resolve })
      }
      if (url.pathname === '/api/v1/blindspot/samples') {
        return Promise.resolve(json({ samples: [blindspotSample()], seen_count: 1, dropped_quota_count: 0 }))
      }
      return Promise.resolve(json({ error: { code: 'not_found', message: 'resource not found' } }, 404))
    }))

    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()
    expect(wrapper.find('[data-testid="neuron-loading"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="neuron-panel"]').exists()).toBe(true)

    resolveNeurons(json([snapshot()]))
    await flushPromises()
    expect(wrapper.find('[data-testid="neuron-loading"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.72 / 1.00')
  })

  it('requires two-step confirmation and posts confirm_unit_id plus reason', async () => {
    const requests = stubWire()
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-confirm"]').exists()).toBe(false)
    await wrapper.find('[data-testid="neuron-lifecycle-sleep"]').trigger('click')
    expect(wrapper.find('[data-testid="neuron-confirm"]').exists()).toBe(true)

    const confirm = wrapper.find('[data-testid="neuron-lifecycle-confirm"]')
    expect(confirm.attributes('disabled')).toBeDefined()

    await wrapper.find('[data-testid="neuron-lifecycle-reason"]').setValue('rotate story')
    expect(wrapper.find('[data-testid="neuron-lifecycle-confirm"]').attributes('disabled')).toBeUndefined()
    await wrapper.find('[data-testid="neuron-lifecycle-confirm"]').trigger('click')
    await flushPromises()

    const lifecycle = requests.filter(req => req.pathname === `/api/v1/units/${unitID}/lifecycle`)
    expect(lifecycle).toHaveLength(1)
    expect(lifecycle[0].method).toBe('POST')
    expect(lifecycle[0].body).toMatchObject({
      action: 'sleep',
      confirm_unit_id: unitID,
      reason: 'rotate story',
    })
    expect(wrapper.find('[data-testid="neuron-confirm"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="neuron-action-notice"]').text()).toContain('休眠')
  })

  it('degrades blindspot sampling on 403 without hiding neuron potential', async () => {
    stubWire({ blindspotStatus: 403 })
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.72 / 1.00')
    const degraded = wrapper.find('[data-testid="neuron-blindspot-degraded"]')
    expect(degraded.exists()).toBe(true)
    expect(degraded.text()).toContain('403')
  })

  it('renders global samples and lifecycle controls with zero neuron snapshots', async () => {
    stubWire({
      snapshots: [],
      blindspot: { samples: [blindspotSample({ signal_id: 'wild-zero-snapshot' })], seen_count: 1, dropped_quota_count: 0 },
    })
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-panel"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="neuron-empty"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="neuron-blindspot-sample"]').text()).toContain('wild-zero-snapshot')
    expect(wrapper.find('[data-testid="neuron-lifecycle"]').exists()).toBe(true)

    await wrapper.find('[data-testid="neuron-lifecycle-sleep"]').trigger('click')
    expect(wrapper.find('[data-testid="neuron-confirm"]').exists()).toBe(true)
  })

  it('degrades blindspot sampling on 403 with zero neuron snapshots', async () => {
    stubWire({ snapshots: [], blindspotStatus: 403 })
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-empty"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="neuron-lifecycle"]').exists()).toBe(true)
    const degraded = wrapper.find('[data-testid="neuron-blindspot-degraded"]')
    expect(degraded.exists()).toBe(true)
    expect(degraded.text()).toContain('403')
  })

  it('refreshes potential, cooldown, and samples while the same unit remains selected', async () => {
    vi.useFakeTimers()
    const options: {
      snapshots?: unknown[]
      blindspot?: { samples?: unknown[]; seen_count?: number; dropped_quota_count?: number }
    } = {
      snapshots: [snapshot({ potential: 0.72, in_cooldown: true })],
      blindspot: { samples: [blindspotSample({ signal_id: 'wild-evt-9' })], seen_count: 1, dropped_quota_count: 0 },
    }
    stubWire(options)
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.72 / 1.00')
    expect(wrapper.find('[data-testid="neuron-cooldown-state"]').text()).toBe('COOLDOWN')
    expect(wrapper.find('[data-testid="neuron-blindspot-sample"]').text()).toContain('wild-evt-9')

    options.snapshots = [snapshot({ potential: 0.31, in_cooldown: false })]
    options.blindspot = {
      samples: [blindspotSample({ signal_id: 'wild-evt-10' })],
      seen_count: 2,
      dropped_quota_count: 1,
    }
    await vi.advanceTimersByTimeAsync(3000)
    await flushPromises()

    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.31 / 1.00')
    expect(wrapper.find('[data-testid="neuron-cooldown-state"]').text()).toBe('READY')
    expect(wrapper.find('[data-testid="neuron-blindspot-sample"]').text()).toContain('wild-evt-10')
    wrapper.unmount()
    vi.useRealTimers()
  })

  it('keeps a slow read in flight instead of superseding it on the refresh cadence', async () => {
    vi.useFakeTimers()
    let neuronRequests = 0
    let activeNeuronReads = 0
    let maxActiveNeuronReads = 0
    let responseVersion = 0
    vi.stubGlobal('fetch', vi.fn((input: string | URL | Request, init?: RequestInit) => {
      const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
      const url = new URL(req.url)
      if (url.pathname === `/api/v1/units/${unitID}/neurons`) {
        neuronRequests += 1
        activeNeuronReads += 1
        maxActiveNeuronReads = Math.max(maxActiveNeuronReads, activeNeuronReads)
        const version = ++responseVersion
        return new Promise<Response>(resolve => {
          setTimeout(() => {
            activeNeuronReads -= 1
            resolve(json([snapshot({
              potential: version === 1 ? 0.72 : 0.31,
              in_cooldown: version === 1,
            })]))
          }, 4000)
        })
      }
      if (url.pathname === '/api/v1/blindspot/samples') {
        return Promise.resolve(json({ samples: [blindspotSample()], seen_count: 1, dropped_quota_count: 0 }))
      }
      return Promise.resolve(json({ error: { code: 'not_found', message: 'resource not found' } }, 404))
    }))

    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()
    expect(neuronRequests).toBe(1)

    await vi.advanceTimersByTimeAsync(3000)
    await flushPromises()
    expect(neuronRequests).toBe(1)
    expect(wrapper.find('[data-testid="neuron-loading"]').exists()).toBe(true)

    await vi.advanceTimersByTimeAsync(1000)
    await flushPromises()
    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.72 / 1.00')
    expect(neuronRequests).toBe(1)
    expect(maxActiveNeuronReads).toBe(1)

    await vi.advanceTimersByTimeAsync(3000)
    await flushPromises()
    expect(neuronRequests).toBe(2)
    expect(maxActiveNeuronReads).toBe(1)

    await vi.advanceTimersByTimeAsync(4000)
    await flushPromises()
    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.31 / 1.00')
    expect(maxActiveNeuronReads).toBe(1)

    wrapper.unmount()
    vi.useRealTimers()
  })

  it('discards delayed old responses after identity changes or unmount', async () => {
    vi.useFakeTimers()
    const unitB = 'unit-b'
    let resolveOld: (response: Response) => void = () => {}
    let oldRequested = false
    let fetchCount = 0
    vi.stubGlobal('fetch', vi.fn((input: string | URL | Request, init?: RequestInit) => {
      fetchCount += 1
      const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
      const url = new URL(req.url)
      if (url.pathname === `/api/v1/units/${unitID}/neurons`) {
        return new Promise<Response>(resolve => {
          oldRequested = true
          resolveOld = resolve
        })
      }
      if (url.pathname === `/api/v1/units/${unitB}/neurons`) {
        return Promise.resolve(json([snapshot({ unit_id: unitB, resource_key: 'story-b', potential: 0.25, in_cooldown: false })]))
      }
      if (url.pathname === '/api/v1/blindspot/samples') {
        return Promise.resolve(json({ samples: [blindspotSample()], seen_count: 1, dropped_quota_count: 0 }))
      }
      return Promise.resolve(json({ error: { code: 'not_found', message: 'resource not found' } }, 404))
    }))

    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()
    expect(oldRequested).toBe(true)

    await wrapper.setProps({ unitId: unitB })
    await flushPromises()
    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.25 / 1.00')
    const afterSwitch = fetchCount

    resolveOld(json([snapshot({ resource_key: 'stale-story', potential: 0.99, in_cooldown: true })]))
    await flushPromises()
    expect(wrapper.find('[data-testid="neuron-potential"]').text()).toBe('0.25 / 1.00')
    expect(wrapper.text()).not.toContain('stale-story')

    wrapper.unmount()
    await vi.advanceTimersByTimeAsync(9000)
    await flushPromises()
    expect(fetchCount).toBe(afterSwitch)
    vi.useRealTimers()
  })

  it('renders per-story lineage, signed negative potential, and both polarities of mixed evidence', async () => {
    stubWire({
      snapshots: [
        snapshot({
          resource_key: 'story-a',
          potential: 0.72,
          top_evidence: [
            {
              evidence_key: 'evt-story-a-positive',
              max_pos: 0.72,
              max_neg: 0,
              anchor_at: fixedTime,
              contribution: 0.72,
              source: 'neuron.euv_story_research:entry',
            },
          ],
        }),
        snapshot({
          resource_key: 'story-b',
          potential: -0.35,
          top_evidence: [
            {
              evidence_key: 'evt-mixed',
              max_pos: 0.8,
              max_neg: 0.4,
              anchor_at: fixedTime,
              contribution: 0.4,
              source: 'neuron.euv_story_research:entry',
            },
          ],
        }),
      ],
    })
    const wrapper = mount(NeuronBlindspotPanel, { props: { unitId: unitID } })
    await flushPromises()

    const cards = wrapper.findAll('[data-testid="neuron-snapshot"]')
    expect(cards).toHaveLength(2)
    expect(cards[0].text()).toContain('story-a')
    expect(cards[0].text()).toContain('evt-story-a-positive')
    expect(cards[0].text()).not.toContain('evt-mixed')
    expect(cards[1].text()).toContain('story-b')
    expect(cards[1].find('[data-testid="neuron-potential"]').text()).toBe('-0.35 / 1.00')
    expect(cards[1].text()).not.toContain('evt-story-a-positive')

    const positiveItems = cards[1].findAll('[data-testid="neuron-positive-evidence-item"]')
    expect(positiveItems).toHaveLength(1)
    expect(positiveItems[0].text()).toContain('evt-mixed')
    expect(positiveItems[0].text()).toContain('+0.80')
    const negativeItems = cards[1].findAll('[data-testid="neuron-negative-evidence-item"]')
    expect(negativeItems).toHaveLength(1)
    expect(negativeItems[0].text()).toContain('evt-mixed')
    expect(negativeItems[0].text()).toContain('-0.40')
    expect(positiveItems[0].text()).toContain('+0.40')
  })

  it('keeps lifecycle and global blindspot reachable with zero snapshots and wakes a dormant unit after Topology remount', async () => {
    let unitStatus = 'ACTIVE'
    const requests: { pathname: string; search: URLSearchParams; body: Record<string, unknown> | null }[] = []
    vi.stubGlobal('WebSocket', SilentSocket)
    vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
      const url = new URL(req.url)
      let body: Record<string, unknown> | null = null
      if (req.method !== 'GET' && req.method !== 'HEAD') {
        const text = await req.clone().text()
        if (text) {
          try {
            body = JSON.parse(text) as Record<string, unknown>
          } catch {
            body = null
          }
        }
      }
      requests.push({ pathname: url.pathname, search: url.searchParams, body })
      if (url.pathname === '/api/v1/whoami') {
        return json({
          principal: { type: 'user', id: 'local-dev-owner', is_local_dev_owner: true },
          dev_mode: true,
          allow_viewpoint_switch: true,
          db_driver: 'sqlite',
        })
      }
      if (url.pathname === '/api/v1/overview') {
        return json({ kpis: { active_units: 1 }, in_flight: [] })
      }
      if (url.pathname === '/api/v1/directories') {
        return json({
          directories: [{
            path: '/', visibility: 'public', effective_visibility: 'public', vault_fence: false,
            can_operate: true, can_govern: true, active_unit_count: 1,
          }],
          archived_unit_count: 0,
        })
      }
      if (url.pathname === '/api/v1/directories/detail') {
        return json({
          path: '/', visibility: 'public', effective_visibility: 'public', vault_fence: false,
          can_operate: true, can_govern: true, active_unit_count: 1, can_read: true,
          effective_role: 'owner',
          units: [{
            unit_id: unitID, plan_revision: 'rev-neuron-1', source_path: 'neuron/euv-unit.nerv.hcl',
            status: unitStatus, authz_epoch: 3, created_at: fixedTime, updated_at: fixedTime, dir_path: '/',
          }],
        })
      }
      if (url.pathname === `/api/v1/units/${unitID}/topology`) {
        return json({
          mode: 'aggregated', plan_revision: 'rev-neuron-1',
          nodes: [{ address: 'signal.erya_context_linked.links', kind: 'signal', col: 0, in_flight_count: 1 }],
          edges: [], instances: [], source_files: [],
        })
      }
      if (url.pathname === `/api/v1/units/${unitID}/neurons`) {
        return json([])
      }
      if (url.pathname === '/api/v1/blindspot/samples') {
        return json({
          samples: [blindspotSample({ signal_id: 'wild-global-zero' })],
          seen_count: 1,
          dropped_quota_count: 0,
        })
      }
      if (url.pathname === '/api/v1/shadow/summary' || url.pathname === '/api/v1/shadow/diffs') {
        return json([])
      }
      if (url.pathname === `/api/v1/units/${unitID}/lifecycle` && req.method === 'POST') {
        const action = typeof body?.action === 'string' ? body.action : 'sleep'
        unitStatus = action === 'sleep' ? 'DORMANT' : action === 'wake' ? 'ACTIVE' : 'RESOLVED'
        return json({ unit_id: unitID, action, status: unitStatus, reason: body?.reason ?? '' })
      }
      return json({ error: { code: 'not_found', message: 'resource not found' } }, 404)
    }))

    await router.replace({ path: '/topology', query: { unit: unitID } })
    const app = mount(App, { global: { plugins: [router] }, attachTo: document.body })
    await flushPromises()
    await vi.waitFor(() => {
      expect(app.find('[data-testid="neuron-panel"]').exists()).toBe(true)
    })
    expect(requests.some(req => req.pathname === '/api/v1/directories'
      && req.search.get('include_dormant') === '1')).toBe(true)
    expect(requests.some(req => req.pathname === '/api/v1/directories/detail'
      && req.search.get('include_dormant') === '1')).toBe(true)
    expect(app.find('[data-testid="neuron-empty"]').exists()).toBe(true)
    expect(app.find('[data-testid="neuron-blindspot-sample"]').text()).toContain('wild-global-zero')
    expect(app.get('[data-testid="inspector"]').isVisible()).toBe(true)

    await app.get('[data-testid="neuron-lifecycle-sleep"]').trigger('click')
    await app.get('[data-testid="neuron-lifecycle-reason"]').setValue('sleep for topology remount')
    await app.get('[data-testid="neuron-lifecycle-confirm"]').trigger('click')
    await vi.waitFor(() => {
      expect(requests.some(req => req.pathname === `/api/v1/units/${unitID}/lifecycle`
        && req.body?.action === 'sleep')).toBe(true)
    })
    expect(unitStatus).toBe('DORMANT')
    app.unmount()

    await router.replace({ path: '/topology', query: { unit: unitID } })
    const remounted = mount(App, { global: { plugins: [router] }, attachTo: document.body })
    await flushPromises()
    await vi.waitFor(() => {
      expect(remounted.find(`[data-unit-id="${unitID}"]`).exists()).toBe(true)
    })
    const dormantUnit = remounted.get(`[data-unit-id="${unitID}"]`)
    expect(dormantUnit.text()).toContain(unitID)
    await vi.waitFor(() => {
      expect(remounted.find('[data-testid="neuron-lifecycle-wake"]').exists()).toBe(true)
    })
    if (!remounted.get('[data-testid="inspector"]').isVisible()) {
      await dormantUnit.get('button').trigger('click')
      await flushPromises()
    }
    await remounted.get('[data-testid="neuron-lifecycle-wake"]').trigger('click')
    await remounted.get('[data-testid="neuron-lifecycle-reason"]').setValue('wake after dormant remount')
    await remounted.get('[data-testid="neuron-lifecycle-confirm"]').trigger('click')
    await vi.waitFor(() => {
      expect(requests.some(req => req.pathname === `/api/v1/units/${unitID}/lifecycle`
        && req.body?.action === 'wake'
        && req.body?.confirm_unit_id === unitID)).toBe(true)
    })
    expect(unitStatus).toBe('ACTIVE')
  })
})
