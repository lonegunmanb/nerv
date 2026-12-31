import { describe, it, expect, afterEach, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount, type VueWrapper } from '@vue/test-utils'
import App from '../App.vue'
import PrimitiveGlyph from '../components/PrimitiveGlyph.vue'
import { apiFetch, authState, NotFoundError, readStoredBearerToken } from '../api/client'
import { router } from '../router'
import tokens from '../styles/tokens.css?raw'

const source = '/ops/ci'
const target = '/ops/发布'
const vault = '/sec/vault'
const viewOnly = '/ops/view-only'
const unitID = 'release+42'
const resourceKey = 'repo/引擎#42 & retry'
const fixedTime = '2026-01-01T00:00:00Z'
const routes = { who: '/api/v1/whoami', dirs: '/api/v1/directories', overview: '/api/v1/overview',
  detail: '/api/v1/directories/detail', grants: '/api/v1/directories/grants',
  settings: '/api/v1/directories/settings', move: '/api/v1/units/move' }
const revoke = `/api/v1/units/${encodeURIComponent(unitID)}/revoke`
const kpis = { active_units: 17, in_flight_instances: 11, pending_triage_actions: 7,
  active_cooldowns: 3, expired_timeouts: 2 }

function directory(path: string, can_govern = true, can_operate = can_govern,
  visibility = 'public', vault_fence = false) {
  return { path, visibility, effective_visibility: visibility, can_govern, can_operate, vault_fence, active_unit_count: 4 }
}

function radar(id: string, urgency_rank: number, extra = {}) {
  return { unit_id: id, dir_path: source, resource_key: resourceKey, urgency_rank,
    gate_slots: { filled: 0, total: 0 }, timeout_state: {}, reflex_state: {}, ...extra }
}

const radarItems = [
  radar('await-checks', 1, { gate_slots: { filled: 3, total: 4, missing_slots: ['independent-review'] } }),
  radar('cool-off', 3, { reflex_state: { phase: 'SUCCEEDED', cooldown_remaining_ms: 252_000, suppressed_cooldown_count: 13 } }),
  radar(unitID, 6, { reflex_state: { phase: 'MANUAL_REVIEW' } }),
  radar('expired-sla', 5, { timeout_state: { phase: 'EXPIRED' } }),
  radar('check-receipt', 4, { reflex_state: { phase: 'RECONCILING' } }),
  radar('armed-sla', 2, { timeout_state: { phase: 'ARMED', remaining_ms: 1_122_000 } }),
]
const privateItem = radar('vault-only-unit', 6, { dir_path: vault, can_operate: true,
  gate_slots: { filled: 3, total: 4, missing_slots: ['vault-only-slot'] } })
const units = ['first', 'second', 'third', 'fourth'].map(unit_id => ({ unit_id, dir_path: source,
  status: 'ACTIVE', plan_revision: 'abc123', source_path: `active/ops/ci/${unit_id}.nerv.hcl`, authz_epoch: 5,
  created_at: fixedTime, updated_at: fixedTime }))

function whoami(dev = true, switchAllowed = dev, type = 'user', id = 'local-dev-owner') {
  return { principal: { type, id, is_local_dev_owner: dev && id === 'local-dev-owner' },
    dev_mode: dev, allow_viewpoint_switch: switchAllowed, db_driver: 'sqlite' }
}

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } })
}

const notFound = () => json({ error: { code: 'not_found', message: 'resource not found' } }, 404)
const unauthorized = () => json({ error: { code: 'unauthorized', message: 'unauthorized' } }, 401)

interface WireRequest {
  method: string
  url: URL
  headers: Headers
  body: unknown
}

type Intercept = (request: WireRequest) => Response | Promise<Response> | undefined

class BrowserSocket extends EventTarget {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSED = 3
  static connections: BrowserSocket[] = []
  readonly url: URL
  readyState = BrowserSocket.CONNECTING
  onopen: ((event: Event) => void) | null = null
  onclose: ((event: CloseEvent) => void) | null = null
  onmessage: ((event: MessageEvent) => void) | null = null

  constructor(url: string | URL) {
    super()
    this.url = new URL(url)
    BrowserSocket.connections.push(this)
  }

  open() {
    this.readyState = BrowserSocket.OPEN
    const event = new Event('open')
    this.dispatchEvent(event)
    this.onopen?.(event)
  }

  receive(seq: number, summary = `pulse-${seq}-end`, dir_path = source) {
    const event = new MessageEvent('message', { data: JSON.stringify({ seq, summary, dir_path,
      unit_id: unitID, timestamp: fixedTime, kind: 'gate_updated' }) })
    this.dispatchEvent(event)
    this.onmessage?.(event)
  }

  close = vi.fn(() => {
    if (this.readyState === BrowserSocket.CLOSED) return
    this.readyState = BrowserSocket.CLOSED
    const event = new CloseEvent('close')
    this.dispatchEvent(event)
    this.onclose?.(event)
  })
}

function defaultResponse({ url }: WireRequest) {
  switch (url.pathname) {
    case routes.who: return json(whoami())
    case routes.dirs: return json({ directories: [directory('/'), directory(source), directory(target),
      directory(viewOnly, false), directory(vault, true, true, 'private', true)], archived_unit_count: 28 })
    case routes.overview: return json({ kpis, in_flight: radarItems })
    case routes.detail: {
      const path = url.searchParams.get('path') ?? '/'
      return json({ ...directory(path), can_read: true, effective_role: 'owner', units: path === source ? units : [] })
    }
    case routes.grants: return json({ path: url.searchParams.get('path'), direct: [], inherited: [] })
    default: return notFound()
  }
}

function mockBrowser(intercept?: Intercept) {
  Object.assign(authState, { mode: 'dev_owner', actAsType: 'user', actAsID: '', bearerToken: '', whoami: null })
  BrowserSocket.connections = []
  vi.stubGlobal('WebSocket', BrowserSocket)
  const requests: WireRequest[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const req = new Request(input instanceof Request ? input : new URL(input, window.location.origin), init)
    const raw = req.body === null ? '' : await req.text()
    const record = { method: req.method, url: new URL(req.url), headers: req.headers,
      body: raw === '' ? undefined : JSON.parse(raw) as unknown }
    requests.push(record)
    return intercept?.(record) ?? defaultResponse(record)
  }))
  return {
    requests,
    calls: (path: string, method = 'GET') => requests.filter(r => r.url.pathname === path && r.method === method),
  }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>(done => { resolve = done })
  return { promise, resolve }
}

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
  window.localStorage?.removeItem?.('nerv.bearerToken')
})

async function open(path = '/') {
  await router.replace(path)
  const app = mount(App, { global: { plugins: [router] }, attachTo: document.body })
  await flushPromises()
  return app
}

async function openWithTokens(path = '/') {
  const app = await open(path)
  const style = document.createElement('style')
  style.textContent = tokens
  app.element.prepend(style)
  return app
}

// Use semantic controls for actions and stable attributes for data rows, whose labels can contain arbitrary IDs.
const testID = (id: string) => `[data-testid="${id}"]`
const dir = (path: string) => `[data-directory-path="${path}"]`
const unit = (id: string) => `[data-unit-id="${id}"]`
const row = (app: VueWrapper, id: string) => app.get(`${testID('radar-row')}${unit(id)}`)
const tab = (id: string) => `[role="tab"][data-tab="${id}"]`

async function click(app: VueWrapper, selector: string, options?: Record<string, unknown>) {
  await app.get(selector).trigger('click', options)
  await flushPromises()
}

async function actAsAgent(app: VueWrapper) {
  await click(app, testID('viewpoint-toggle'))
  await app.get('select[name="act_as_type"]').setValue('agent')
  await app.get('input[name="act_as_id"]').setValue('bot-1')
  await app.get(testID('viewpoint-form')).trigger('submit')
  await flushPromises()
}

async function drag(app: VueWrapper, id: string, targetSelector: string) {
  const dataTransfer = new DataTransfer()
  await app.get(`${testID('unit-row')}${unit(id)}`).trigger('dragstart', { dataTransfer })
  await app.get(targetSelector).trigger('dragover', { dataTransfer })
  await app.get(targetSelector).trigger('drop', { dataTransfer })
  await flushPromises()
}

// Probe 1: Distinct 4 + 3 glyphs, hard edge geometry, cooldown, lock and HUD visual contracts.
// Probe 2: Viewpoint/token transitions across real REST/WS serialization, protected search and stale-context recovery.
// Probe 3: KPI and inspector reads, explicit permission overrides, and exact revoke confirmation/wire data.
// Probe 4: Owner gates, grant scope and roles, settings, mixed moves and the non-droppable archive.
// Probe 5: Runnable router baseline here; actual go:embed, HTTP and CLI assembly in internal/webui/embed_test.go.
describe('Slice 043 HUD Overview and Directories / Adversarial', () => {
  it('mounts all four workspaces through the production router', async () => {
    mockBrowser()
    const app = await open()
    for (const path of ['/', '/topology', '/actions', '/directories']) {
      await router.push(path)
      await flushPromises()
      expect(router.currentRoute.value.matched).toHaveLength(1)
      expect(app.find('main').exists()).toBe(true)
    }
  })

  it('uses browser storage and tolerates a storage object without getItem', () => {
    const storage = vi.spyOn(window, 'localStorage', 'get')
    try {
      const getItem = vi.fn(() => 'fixture-token')
      storage.mockReturnValue({ getItem } as unknown as Storage)
      expect(readStoredBearerToken()).toBe('fixture-token')
      expect(getItem).toHaveBeenCalledWith('nerv.bearerToken')
      storage.mockReturnValue({} as Storage)
      expect(readStoredBearerToken()).toBeNull()
    } finally {
      storage.mockRestore()
    }
  })

  it.skip('PENDING_IMPL: renders all seven distinct hard edge glyphs and instance badges', () => {
    const kinds = ['signal', 'gate', 'timeout', 'neuron', 'judge', 'task', 'reflex'] as const
    const shapes = kinds.map(kind => {
      const glyph = mount(PrimitiveGlyph, { props: { kind, badgeCount: 3 } })
      const svg = glyph.get('svg')
      expect(svg.attributes('shape-rendering')).toBe('geometricPrecision')
      expect(svg.text()).toMatch(/×\s*3/)
      const outline = svg.findAll('path,polygon,polyline,line,rect,circle').map(shape => shape.html())
      expect(outline.length).toBeGreaterThan(0)
      for (const polygon of svg.findAll('polygon')) {
        expect((polygon.attributes('points')?.match(/-?\d+(?:\.\d+)?/g) ?? []).length / 2).toBeLessThanOrEqual(6)
      }
      return outline.join('')
    })
    expect(new Set(shapes).size).toBe(7)
    const signal = mount(PrimitiveGlyph, { props: { kind: 'signal' } })
    const arcs = signal.findAll('path').flatMap(p => p.attributes('d')?.match(/[Aa]/g) ?? [])
    expect(arcs).toHaveLength(2)
    const gate = mount(PrimitiveGlyph, { props: { kind: 'gate' } })
    const vertices = [6, 6, 34, 6, 46, 20, 34, 34, 6, 34]
    const paths = gate.findAll('path[d], polygon[points]').map(el =>
      (el.attributes('d') ?? el.attributes('points') ?? '').match(/-?\d+(?:\.\d+)?/g)?.map(Number))
    expect(paths).toContainEqual(vertices)
  })

  it.skip('PENDING_IMPL: cooldown decoration and nib lock appear only in their respective states', async () => {
    const reflex = mount(PrimitiveGlyph, { props: { kind: 'reflex', state: 'SUCCEEDED', cooldownRemainingMs: 252_000 } })
    const amberDash = '[stroke="#DFB564" i][stroke-dasharray]'
    expect(reflex.find(amberDash).exists()).toBe(true)
    expect(reflex.text()).toMatch(/CD\s+04:12/)
    await reflex.setProps({ cooldownRemainingMs: 0 })
    expect(reflex.find(amberDash).exists()).toBe(false)
    expect(reflex.text()).not.toMatch(/\bCD\b/)
    const task = mount(PrimitiveGlyph, { props: { kind: 'task', nibMissing: true } })
    expect(task.text()).toContain('[⊘ 需 nib]')
    await task.setProps({ nibMissing: false })
    expect(task.text()).not.toContain('[⊘ 需 nib]')
  })

  it.skip('PENDING_IMPL: HUD uses approved palette, hard edges, readable weights and reduced motion', async () => {
    mockBrowser()
    const app = await openWithTokens()
    const expected = { 'bg-void': '0F1722', 'bg-surface': '151E2C', 'bg-elevated': '1B2638', 'bg-inset': '121A26',
      'border-subtle': '222F42', 'border-strong': '2F3F57', 'reticle-corner': '5A6F8C',
      'text-primary': 'C2CCD9', 'text-secondary': '8C9BAE', 'text-muted': '8394A9' }
    for (const [name, hex] of Object.entries(expected)) {
      expect(tokens).toMatch(new RegExp(`--nerv-${name}\\s*:\\s*#${hex}\\b`, 'i'))
    }
    expect(tokens).toMatch(/font-variant-numeric\s*:\s*tabular-nums/)
    expect(tokens).toMatch(/@media\s*\(prefers-reduced-motion:\s*reduce\)/)
    expect(tokens).not.toMatch(/font-weight\s*:\s*[1-3]00\b|border-radius\s*:\s*[1-9]/)
    const header = app.get('header')
    expect(header.text()).toContain('NERV')
    expect(header.text()).toContain('DB: sqlite')
    expect(header.findAll('nav a').map(a => a.attributes('href'))).toEqual(['/', '/topology', '/actions', '/directories'])
    expect(getComputedStyle(header.element).height).toBe('44px')
    await click(app, testID('radar-row'))
    const inspector = app.get(testID('inspector'))
    expect(getComputedStyle(inspector.element).width).toBe('360px')
    expect(['absolute', 'fixed']).not.toContain(getComputedStyle(inspector.element).position)
    const drawer = app.get(testID('pulse-drawer'))
    expect(getComputedStyle(drawer.element).height).toBe('34px')
    await click(app, testID('pulse-toggle'))
    expect(getComputedStyle(drawer.element).height).toBe('176px')
  })

  it.skip('PENDING_IMPL: waits for whoami, prompts on 401 and reconnects with the Bearer query only after success', async () => {
    const token = 'fixture+token&value'
    const identity = deferred<Response>()
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.who) return
      return r.headers.get('Authorization') === `Bearer ${token}` ? identity.promise : unauthorized()
    })
    const app = await open()
    expect(wire.calls(routes.who)).toHaveLength(1)
    expect(BrowserSocket.connections).toHaveLength(0)
    const dialog = app.get(`${testID('token-dialog')}[role="dialog"]`)
    await dialog.get('input[type="password"]').setValue(token)
    await dialog.get('form').trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.who).at(-1)?.headers.get('Authorization')).toBe(`Bearer ${token}`)
    expect(BrowserSocket.connections).toHaveLength(0)
    identity.resolve(json(whoami(false, false, 'agent', 'token-agent')))
    await flushPromises()
    expect(BrowserSocket.connections).toHaveLength(1)
    const { url } = BrowserSocket.connections[0]!
    expect(url.host).toBe(window.location.host)
    expect(url.protocol).toBe(window.location.protocol === 'https:' ? 'wss:' : 'ws:')
    expect(url.pathname).toBe('/api/v1/ws')
    expect([...url.searchParams]).toEqual([['token', token]])
    expect(wire.calls(routes.dirs).at(-1)?.headers.get('Authorization')).toBe(`Bearer ${token}`)
    expect(app.find(testID('token-dialog')).exists()).toBe(false)
  })

  it.skip('PENDING_IMPL: distinguishes a 404 from a 403 and omits act-as headers unless allowed', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.overview) return notFound()
      if (r.url.pathname === routes.grants) return json({ error: { code: 'forbidden', message: 'owner required' } }, 403)
    })
    Object.assign(authState, { mode: 'act_as', actAsType: 'agent', actAsID: 'bot-1', whoami: whoami(true, false) })
    await expect(apiFetch(`${routes.overview}?dir=${vault}`)).rejects.toBeInstanceOf(NotFoundError)
    const headers = wire.calls(routes.overview)[0]?.headers
    expect(headers).toBeDefined()
    expect(headers?.has('X-Nerv-Act-As-Type')).toBe(false)
    expect(headers?.has('X-Nerv-Act-As-ID')).toBe(false)
    await expect(apiFetch(`${routes.grants}?path=${source}`)).rejects.toThrow('owner required')
  })

  it.skip('PENDING_IMPL: switching to agent replaces REST/WS credentials, clears private search and recovers root', async () => {
    const newScope = deferred<Response>()
    const wire = mockBrowser(r => {
      const agent = r.headers.get('X-Nerv-Act-As-Type') === 'agent' && r.headers.get('X-Nerv-Act-As-ID') === 'bot-1'
      switch (r.url.pathname) {
        case routes.who: return json(agent ? whoami(true, true, 'agent', 'bot-1') : whoami())
        case routes.dirs:
          return agent ? newScope.promise : undefined
        case routes.overview: {
          const scope = r.url.searchParams.get('dir') ?? '/'
          if (agent && scope === vault) return notFound()
          return json({ kpis, in_flight: agent ? radarItems : scope === vault ? [privateItem] : [...radarItems, privateItem] })
        }
      }
    })
    const app = await open()
    await click(app, dir(vault))
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe(vault)
    await row(app, privateItem.unit_id).trigger('click')
    expect(app.get(testID('inspector')).text()).toContain('vault-only-slot')
    await app.trigger('keydown', { key: 'k', metaKey: true })
    await app.get(testID('search-input')).setValue('vault')
    const results = app.get(testID('search-results'))
    expect(results.text()).toContain(vault)
    expect(results.text()).toContain(privateItem.unit_id)
    await app.get(testID('search-input')).trigger('keydown', { key: 'Escape' })
    const initial = BrowserSocket.connections[0]!
    expect(initial.url.search).toBe('')
    initial.open()
    await actAsAgent(app)
    expect(initial.close).toHaveBeenCalledTimes(1)
    const agentCalls = wire.requests.filter(r => r.headers.get('X-Nerv-Act-As-ID') === 'bot-1')
    expect(agentCalls.map(r => r.url.pathname)).toEqual(expect.arrayContaining([routes.who, routes.dirs, routes.overview]))
    for (const { headers } of agentCalls) expect(headers.get('X-Nerv-Act-As-Type')).toBe('agent')
    expect(BrowserSocket.connections).toHaveLength(2)
    expect(Object.fromEntries(BrowserSocket.connections[1]!.url.searchParams)).toEqual({
      act_as_type: 'agent', act_as_id: 'bot-1',
    })
    await app.trigger('keydown', { key: 'k', metaKey: true })
    await app.get(testID('search-input')).setValue('vault')
    expect(app.get(testID('search-results')).text()).not.toMatch(/\/sec\/vault|vault-only-unit/)
    newScope.resolve(json({ directories: [directory(source, false)], archived_unit_count: 0 }))
    await flushPromises()
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe('/')
    expect(app.find(dir(vault)).exists()).toBe(false)
    expect(app.text()).not.toMatch(/vault-only-slot|vault-only-unit/)
    await app.get(testID('search-input')).setValue('await-checks')
    expect(app.get(testID('search-results')).text()).toContain('await-checks')
    expect(wire.requests.every(r => [routes.who, routes.dirs, routes.overview].includes(r.url.pathname))).toBe(true)
  })

  it.skip('PENDING_IMPL: a delayed response and socket frame from the old identity cannot refill the new HUD', async () => {
    const stale = deferred<Response>()
    let ownerListRequests = 0
    const wire = mockBrowser(r => {
      const agent = r.headers.get('X-Nerv-Act-As-ID') === 'bot-1'
      if (r.url.pathname === routes.who && agent) return json(whoami(true, true, 'agent', 'bot-1'))
      if (r.url.pathname === routes.dirs && !agent && ++ownerListRequests === 1) return stale.promise
      if (r.url.pathname === routes.dirs && agent) return json({ directories: [directory(source, false)], archived_unit_count: 0 })
    })
    const app = await open()
    expect(wire.calls(routes.dirs)).not.toHaveLength(0)
    const old = BrowserSocket.connections[0]!
    await actAsAgent(app)
    stale.resolve(json({ directories: [directory(vault, true, true, 'private', true)], archived_unit_count: 28 }))
    old.receive(1, 'old-identity-frame', vault)
    await click(app, testID('pulse-toggle'))
    expect(app.get(testID('pulse-drawer')).text()).not.toContain('old-identity-frame')
    expect(app.find(dir(vault)).exists()).toBe(false)
    expect(app.find(dir(source)).exists()).toBe(true)
  })

  it.skip('PENDING_IMPL: overview recovers from a 404 for the selected directory without an identity switch', async () => {
    const wire = mockBrowser(r => r.url.pathname === routes.overview && r.url.searchParams.get('dir') === vault
      ? notFound() : undefined)
    const app = await open()
    await row(app, 'await-checks').trigger('click')
    expect(app.get(testID('inspector')).text()).toContain('independent-review')
    await click(app, dir(vault))
    const scopes = wire.calls(routes.overview).map(r => r.url.searchParams.get('dir'))
    expect(scopes.slice(-2)).toEqual([vault, '/'])
    expect(app.text()).not.toContain('independent-review')
    expect(row(app, 'await-checks').isVisible()).toBe(true)
  })

  it.skip('PENDING_IMPL: debounces pulse refreshes and displays only the most recent 100 frames', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    const wire = mockBrowser()
    const app = await open()
    const baseline = wire.calls(routes.overview).length
    expect(baseline).toBeGreaterThan(0)
    const socket = BrowserSocket.connections[0]!
    socket.open()
    for (let seq = 1; seq <= 103; seq++) socket.receive(seq)
    await vi.advanceTimersByTimeAsync(299)
    expect(wire.calls(routes.overview)).toHaveLength(baseline)
    await vi.advanceTimersByTimeAsync(1)
    expect(wire.calls(routes.overview)).toHaveLength(baseline + 1)
    await click(app, testID('pulse-toggle'))
    const pulses = app.get(testID('pulse-drawer')).findAll(testID('pulse-event')).map(event => event.text())
    expect(pulses).toHaveLength(100)
    expect(new Set(pulses.join(' ').match(/pulse-\d+-end/g))).toEqual(
      new Set(Array.from({ length: 100 }, (_, i) => `pulse-${i + 4}-end`)),
    )
  })

  it.skip('PENDING_IMPL: reconnects with exponential backoff capped at eight seconds', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    mockBrowser()
    await open()
    expect(BrowserSocket.connections).toHaveLength(1)
    for (const [attempt, delay] of [1000, 2000, 4000, 8000, 8000].entries()) {
      BrowserSocket.connections.at(-1)!.close()
      await vi.advanceTimersByTimeAsync(delay - 1)
      expect(BrowserSocket.connections).toHaveLength(attempt + 1)
      await vi.advanceTimersByTimeAsync(1)
      expect(BrowserSocket.connections).toHaveLength(attempt + 2)
    }
  })

  it.skip('PENDING_IMPL: renders all KPI values, prioritizes radar rows and inspects slot, timeout and cooldown data', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date(fixedTime))
    mockBrowser()
    const app = await open()
    expect(app.findAll(testID('kpi-card'))).toHaveLength(5)
    for (const [key, value] of Object.entries(kpis)) {
      expect(app.get(`[data-kpi="${key}"]`).text()).toMatch(new RegExp(`\\b${value}\\b`))
    }
    expect(app.findAll(testID('radar-row')).map(r => r.attributes('data-unit-id'))).toEqual(
      [unitID, 'expired-sla', 'check-receipt', 'cool-off', 'armed-sla', 'await-checks'],
    )
    expect(row(app, unitID).text()).toMatch(/MANUAL_REVIEW|待人工裁决/)
    expect(row(app, 'expired-sla').text()).toMatch(/EXPIRED|超时/)
    expect(row(app, 'check-receipt').text()).toMatch(/RECONCILING|对账/)
    expect(row(app, 'cool-off').text()).toMatch(/抑制\s*13/)
    expect(row(app, 'cool-off').text()).toMatch(/04:12|04m\s+12s/)
    await row(app, 'cool-off').trigger('click')
    const inspect = app.get(testID('inspector'))
    expect(inspect.text()).toMatch(/04:12|04m\s+12s/)
    expect(inspect.text()).toMatch(/抑制\s*13/)
    await row(app, 'armed-sla').trigger('click')
    expect(inspect.text()).toMatch(/18:42|18m\s+42s/)
    await row(app, 'await-checks').trigger('click')
    expect(inspect.text()).toContain('independent-review')
    expect(inspect.text()).toMatch(/3\s*\/\s*4/)
    await click(app, `${testID('inspector')} a[href^="/topology?"]`)
    expect(router.currentRoute.value.path).toBe('/topology')
    expect(router.currentRoute.value.query).toEqual({ unit: 'await-checks', instance: resourceKey })
  })

  it.skip.each([
    ['item false overrides directory true', false, true, false],
    ['directory true is used when the item omits permission', undefined, true, true],
    ['directory false keeps a Viewer read only', undefined, false, false],
    ['missing directory permission fails closed', undefined, undefined, false],
    ['item true overrides directory false', true, false, true],
  ] as const)('PENDING_IMPL: revoke visibility: %s', async (_, itemPermission, directoryPermission, visible) => {
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) return json({ directories: directoryPermission === undefined
        ? [directory('/')]
        : [directory(source, false, directoryPermission)], archived_unit_count: 0 })
      if (r.url.pathname === routes.overview) return json({ kpis, in_flight: [radar(unitID, 6,
        { can_operate: itemPermission, reflex_state: { phase: 'UNKNOWN' } })] })
    })
    const app = await open()
    await row(app, unitID).trigger('click')
    expect(app.get(testID('inspector')).text()).toContain(unitID)
    expect(app.find(testID('revoke-open')).exists()).toBe(visible)
    expect(wire.calls(revoke, 'POST')).toHaveLength(0)
  })

  it.skip('PENDING_IMPL: revoke submits only with exact unit ID and a four character trimmed audit reason', async () => {
    const wire = mockBrowser(r => r.method === 'POST' && r.url.pathname === revoke
      ? json({ unit_id: unitID, status: 'ARCHIVED', reason: 'stop' }) : undefined)
    const app = await open()
    await row(app, unitID).trigger('click')
    await click(app, testID('revoke-open'))
    const dialog = app.get(`${testID('revoke-dialog')}[role="dialog"]`)
    const form = dialog.get('form')
    const submit = dialog.get<HTMLButtonElement>('button[type="submit"]')
    const confirm = dialog.get('[name="confirm_unit_id"]')
    const reason = dialog.get('[name="reason"]')
    for (const [id, text] of [[unitID.toUpperCase(), 'stop'], [unitID, ' x  '], [unitID, '   ']]) {
      await confirm.setValue(id)
      await reason.setValue(text)
      expect(submit.element.disabled).toBe(true)
      await form.trigger('submit')
      expect(wire.calls(revoke, 'POST')).toHaveLength(0)
    }
    await reason.setValue('stop')
    expect(submit.element.disabled).toBe(false)
    await form.trigger('submit')
    await flushPromises()
    expect(wire.requests.filter(r => r.method === 'POST').map(r => [r.url.pathname, r.body])).toEqual([
      [revoke, { confirm_unit_id: unitID, reason: 'stop' }],
    ])
  })

  it.skip('PENDING_IMPL: opens four workspace tabs and keeps Viewer grants and settings read only', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) return json({ directories: [directory(source, false)], archived_unit_count: 0 })
      if (r.url.pathname === routes.detail && r.url.searchParams.get('path') === source) {
        return json({ ...directory(source, false), can_read: true, effective_role: 'viewer', units })
      }
    })
    const app = await open('/directories')
    await click(app, dir(source))
    const tabs = app.findAll('[role="tab"]')
    expect(tabs).toHaveLength(4)
    expect(tabs.map(t => t.text())).toEqual([expect.stringContaining('目录内神经'),
      expect.stringContaining('人类成员权限'), expect.stringContaining('Agent / 令牌权限'),
      expect.stringContaining('目录设置')])
    for (const id of ['humans', 'agents']) {
      await click(app, tab(id))
      expect(app.get('[role="tabpanel"]').text()).toContain('需要目录 Owner 治理权限')
    }
    await click(app, tab('settings'))
    const form = app.get('[role="tabpanel"]')
    expect(form.findAll<HTMLInputElement | HTMLSelectElement>('input, select').every(el => el.element.disabled)).toBe(true)
    expect(form.find('[type="submit"]:enabled').exists()).toBe(false)
    expect(wire.calls(routes.grants)).toHaveLength(0)
    expect(wire.calls(routes.settings, 'PATCH')).toHaveLength(0)
  })

  it.skip('PENDING_IMPL: Owner sees direct, inherited and fenced grants, but Agent role choices exclude owner', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.grants) return
      return json({ path: source, fenced_at: '/ops', vault_fence: false,
        direct: [{ principal_type: 'user', principal_id: 'ci-owner', role: 'owner', dir_path: source }],
        inherited: [{ principal_type: 'user', principal_id: 'ops-reader', role: 'viewer', source_dir: '/ops', dir_path: '/ops' },
          { principal_type: 'agent', principal_id: 'ci-owner', role: 'operator', source_dir: '/ops', dir_path: '/ops' }] })
    })
    const app = await open('/directories')
    await click(app, dir(source))
    await click(app, tab('humans'))
    const getPanel = () => app.get('[role="tabpanel"]')
    expect(getPanel().text()).toMatch(/ci-owner/)
    expect(getPanel().text()).toMatch(/ops-reader/)
    expect(getPanel().text()).toMatch(/直授/)
    expect(getPanel().text()).toMatch(/继承/)
    expect(getPanel().text()).toMatch(/截断/)
    expect(getPanel().text()).toContain('/ops')
    expect(getPanel().get('select[name="role"]').findAll('option').map(o => o.element.value)).toContain('owner')
    expect(wire.calls(routes.grants).some(r => r.url.searchParams.get('path') === source)).toBe(true)
    await click(app, tab('agents'))
    const select = getPanel().get('select[name="role"]')
    expect(select.findAll('option').map(o => o.element.value).filter(Boolean).sort()).toEqual(['operator', 'viewer'])
    expect(getPanel().text()).toContain('ci-owner')
    expect(getPanel().text()).not.toContain('ops-reader')
  })

  it.skip('PENDING_IMPL: applies Owner visibility and VaultFence settings through the encoded directory path', async () => {
    const wire = mockBrowser(r => r.url.pathname === routes.settings && r.method === 'PATCH'
      ? json({ ...directory(target, true, true, 'private', true) }) : undefined)
    const app = await open('/directories')
    await click(app, dir(target))
    await click(app, tab('settings'))
    const panel = app.get('[role="tabpanel"]')
    const visibility = panel.get('select[name="visibility"]')
    expect(visibility.findAll('option').map(o => o.element.value).filter(Boolean).sort()).toEqual(['internal', 'private', 'public'])
    await visibility.setValue('private')
    await panel.get('input[type="checkbox"][name="vault_fence"]').setValue(true)
    await panel.get('form').trigger('submit')
    await flushPromises()
    const writes = wire.calls(routes.settings, 'PATCH')
    expect(writes.map(r => [r.url.searchParams.get('path'), r.body])).toEqual([
      [target, { visibility: 'private', vault_fence: true }],
    ])
  })

  it.skip('PENDING_IMPL: stale directory detail 404 realigns to the first readable directory or the empty state', async () => {
    let phase = 0
    const wire = mockBrowser(r => {
      if (!phase) return
      if (r.url.pathname === routes.dirs) return json({ directories: phase === 1 ? [directory(target)] : [], archived_unit_count: 0 })
      if (r.url.pathname === routes.detail && r.url.searchParams.get('path') !== target) return notFound()
      if (r.url.pathname === routes.who) return json(whoami(true, true, 'agent', 'bot-1'))
    })
    const app = await open('/directories')
    expect(app.find(dir(vault)).exists()).toBe(true)
    phase = 1
    await click(app, dir(vault))
    expect(wire.calls(routes.detail).slice(-2).map(r => r.url.searchParams.get('path'))).toEqual([vault, target])
    expect(app.find(dir(vault)).exists()).toBe(false)
    expect(app.get(dir(target)).attributes('aria-current')).toBeTruthy()
    phase = 2
    await actAsAgent(app)
    expect(app.find(dir(target)).exists()).toBe(false)
    expect(app.get(testID('directory-empty')).isVisible()).toBe(true)
    expect(app.findAll(testID('unit-row'))).toHaveLength(0)
  })

  it.skip('PENDING_IMPL: marks a private directory and an independently fenced directory with locks', async () => {
    mockBrowser(r => r.url.pathname === routes.dirs ? json({ directories: [directory(source),
      directory(vault, true, true, 'private'), directory(target, true, true, 'internal', true)],
    archived_unit_count: 0 }) : undefined)
    const app = await openWithTokens('/directories')
    for (const path of [vault, target]) {
      const marker = app.get(dir(path)).get(testID('directory-lock'))
      expect(marker.isVisible()).toBe(true)
      expect(getComputedStyle(marker.element).borderLeftColor).toBe('rgb(223, 123, 126)')
      expect(getComputedStyle(marker.element).borderRightColor).toBe('rgb(223, 123, 126)')
    }
    expect(app.get(dir(source)).find(testID('directory-lock')).exists()).toBe(false)
  })

  it.skip('PENDING_IMPL: uses a read only archive count and rejects drops on the archive and Viewer destinations', async () => {
    const wire = mockBrowser()
    const app = await open('/directories')
    await click(app, dir(source))
    const archive = testID('archive-library')
    expect(app.get(archive).text()).toMatch(/已退役归档库\s*\(28\)/)
    await drag(app, 'first', dir(viewOnly))
    await drag(app, 'first', archive)
    const before = wire.requests.length
    await click(app, archive)
    const panel = app.get(testID('archive-summary'))
    expect(panel.text()).toContain('28')
    expect(panel.text()).toMatch(/墓碑.*只读|只读.*墓碑/)
    expect(panel.find('a[href="/actions"]').exists()).toBe(true)
    expect(panel.find('input,textarea,button[type="submit"],pre,code').exists()).toBe(false)
    expect(wire.calls(routes.move, 'POST')).toHaveLength(0)
    expect(wire.requests.filter(r => r.method !== 'GET')).toEqual([])
    expect(wire.requests.slice(before)).toEqual([])
  })

  it.skip.each([
    ['single', undefined, ['first']],
    ['Ctrl', { ctrlKey: true }, ['first', 'third']],
    ['Shift', { shiftKey: true }, ['first', 'second', 'third']],
  ] as const)('PENDING_IMPL: %s drag moves only selected units and reports independent results', async (_, modifier, ids) => {
    const wire = mockBrowser(r => {
      if (r.method !== 'POST' || r.url.pathname !== routes.move) return
      const request = r.body as { unit_id: string; target_dir: string }
      if (request.unit_id === 'third') return json({ error: { code: 'conflict', message: 'unit already archived' } }, 409)
      return json({ unit_id: request.unit_id, dir_path: request.target_dir, moved: true })
    })
    const app = await open('/directories')
    const unitRow = (id: string) => `${testID('unit-row')}${unit(id)}`
    await click(app, dir(source))
    await click(app, unitRow('first'))
    if (modifier) await click(app, unitRow('third'), modifier)
    expect(wire.calls(routes.move, 'POST')).toHaveLength(0)
    await drag(app, 'first', dir(target))
    const writes = wire.calls(routes.move, 'POST')
    expect(writes).toHaveLength(ids.length)
    for (const request of writes) expect(request.headers.get('Content-Type')).toMatch(/^application\/json\b/)
    expect(writes.map(r => r.body)).toEqual(expect.arrayContaining(ids.map(id => ({ unit_id: id, target_dir: target }))))
    const failed = modifier ? 1 : 0
    expect(app.get('[role="status"]').text()).toMatch(new RegExp(`成功\\s*${ids.length - failed}`))
    if (failed) expect(app.get('[role="status"]').text()).toMatch(/失败\s*1/)
  })
})
