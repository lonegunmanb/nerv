import { describe, it, expect, afterEach, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount, type VueWrapper } from '@vue/test-utils'
import App from '../App.vue'
import PrimitiveGlyph from '../components/PrimitiveGlyph.vue'
import {
  apiFetch,
  authState,
  NotFoundError,
  readStoredBearerToken,
  sessionState,
  switchToDevOwner,
  switchViewpoint,
} from '../api/client'
import { router } from '../router'
import tokens from '../styles/tokens.css?raw'

const source = '/ops/ci'
const target = '/ops/releases-2026'
const vault = '/sec/vault'
const viewOnly = '/ops/view-only'
const unitID = 'release-42'
const resourceKey = 'repo/引擎#42 & retry'
const secondResourceKey = 'repo/引擎#43 & review'
const fixedTime = '2026-01-01T00:00:00Z'
const routes = { who: '/api/v1/whoami', dirs: '/api/v1/directories', overview: '/api/v1/overview',
  detail: '/api/v1/directories/detail', grants: '/api/v1/directories/grants',
  settings: '/api/v1/directories/settings', move: '/api/v1/units/move' }
const revoke = `/api/v1/units/${encodeURIComponent(unitID)}/revoke`
const kpis = { active_units: 17, in_flight_instances: 11, pending_triage_actions: 7,
  active_cooldowns: 3, expired_timeouts: 2 }
const emptyKPIs = { active_units: 0, in_flight_instances: 0, pending_triage_actions: 0,
  active_cooldowns: 0, expired_timeouts: 0 }
const targetKPIs = { ...emptyKPIs, active_units: 2, in_flight_instances: 1 }

function directory(path: string, can_govern = true, can_operate = can_govern,
  visibility = 'public', vault_fence = false) {
  return { path, visibility, effective_visibility: visibility, can_govern, can_operate, vault_fence, active_unit_count: 4 }
}

function radar(id: string, urgency_rank: number, extra = {}) {
  return { unit_id: id, dir_path: source, resource_key: `run/${id}`, urgency_rank,
    gate_slots: { filled: 0, total: 0 }, timeout_state: {}, reflex_state: {}, ...extra }
}

const releaseInstances = [
  { key: resourceKey, missing: 'release-approval', filled: 3, total: 4 },
  { key: secondResourceKey, missing: 'artifact-attestation', filled: 1, total: 2 },
] as const
const radarItems = [
  radar('await-checks', 1, { resource_key: resourceKey,
    gate_slots: { filled: 3, total: 4, missing_slots: ['independent-review'] } }),
  radar('cool-off', 3, { reflex_state: { phase: 'SUCCEEDED', cooldown_remaining_ms: 252_000, suppressed_cooldown_count: 13 } }),
  ...releaseInstances.map(({ key, missing, filled, total }, i) => radar(unitID, i === 0 ? 6 : 1, {
    resource_key: key, gate_slots: { filled, total, missing_slots: [missing] },
    ...(i === 0 ? { reflex_state: { phase: 'MANUAL_REVIEW' } } : {}),
  })),
  radar('expired-sla', 5, { timeout_state: { phase: 'EXPIRED' } }),
  radar('check-receipt', 4, { dir_path: target, reflex_state: { phase: 'RECONCILING' } }),
  radar('armed-sla', 2, { timeout_state: { phase: 'ARMED', remaining_ms: 1_122_000 } }),
]
const privateItem = radar('vault-only-unit', 6, { dir_path: vault, can_operate: true,
  gate_slots: { filled: 3, total: 4, missing_slots: ['vault-only-slot'] } })
const activeUnit = (unit_id: string) => ({ unit_id, dir_path: source,
  status: 'ACTIVE', plan_revision: 'abc123', source_path: `active/ops/ci/${unit_id}.nerv.hcl`, authz_epoch: 5,
  created_at: fixedTime, updated_at: fixedTime })
const units = ['first', 'second', 'third', 'fourth'].map(activeUnit)

function whoami(dev = true, switchAllowed = dev, type = 'user', id = 'local-dev-owner') {
  return { principal: { type, id, is_local_dev_owner: dev && id === 'local-dev-owner' },
    dev_mode: dev, allow_viewpoint_switch: switchAllowed, db_driver: 'sqlite' }
}

function json(value: unknown, status = 200) {
  return new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } })
}

const notFound = () => json({ error: { code: 'not_found', message: 'resource not found' } }, 404)
const unauthorized = () => json({ error: { code: 'unauthorized', message: 'unauthorized' } }, 401)
const forbidden = () => json({ error: { code: 'forbidden', message: 'directory governance required' } }, 403)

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

  networkClose() { this.finishClose(1006, false) }

  close = vi.fn(() => { this.finishClose(1000, true) })

  private finishClose(code: number, wasClean: boolean) {
    if (this.readyState === BrowserSocket.CLOSED) return
    this.readyState = BrowserSocket.CLOSED
    const event = new CloseEvent('close', { code, wasClean })
    this.dispatchEvent(event)
    this.onclose?.(event)
  }
}

function defaultResponse({ method, url }: WireRequest) {
  if (method !== 'GET') return notFound()
  switch (url.pathname) {
    case routes.who: return json(whoami())
    case routes.dirs: return json({ directories: [directory('/'), directory(source), directory(target),
      directory(viewOnly, false), directory(vault, true, true, 'private', true)], archived_unit_count: 28 })
    case routes.overview: {
      const scope = url.searchParams.get('dir') || '/'
      const in_flight = radarItems.filter(item => scope === '/' || item.dir_path === scope || item.dir_path.startsWith(`${scope}/`))
      const counts = scope === '/' || scope === '/ops' ? kpis : scope === target ? targetKPIs
        : scope === source ? { ...kpis, active_units: 15, in_flight_instances: 10 } : emptyKPIs
      return json({ kpis: counts, in_flight })
    }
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
    writes: () => requests.filter(r => r.method !== 'GET'),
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
const row = (app: VueWrapper, id: string, key = `run/${id}`) =>
  app.get(`${testID('radar-row')}${unit(id)}[data-resource-key="${key}"]`)
const radarKeys = (app: VueWrapper) => app.findAll(testID('radar-row')).map(r =>
  [r.attributes('data-unit-id'), r.attributes('data-resource-key')])
const unitRow = (id: string) => `${testID('unit-row')}${unit(id)}`
const unitIDs = (app: VueWrapper) => app.findAll(testID('unit-row')).map(r => r.attributes('data-unit-id'))
const tab = (id: string) => `[role="tab"][data-tab="${id}"]`
const grantRow = (type: 'user' | 'agent', id: string, origin: 'direct' | 'inherited') =>
  `${testID('grant-row')}[data-principal-type="${type}"][data-principal-id="${id}"][data-grant-origin="${origin}"]`
const grantEditors = ['input', 'select', 'textarea', 'button[type="submit"]', testID('grant-delete'), testID('grant-edit')].join(',')

function expectGrantRole(member: ReturnType<VueWrapper['get']>, role: 'owner' | 'operator' | 'viewer') {
  const rendered = member.get(testID('grant-role'))
  const value = rendered.element instanceof HTMLSelectElement ? rendered.element.value : rendered.text()
  expect(value.trim().toLowerCase()).toBe(role)
}

function expectNonEditable(panel: ReturnType<VueWrapper['get']>) {
  for (const field of panel.findAll(grantEditors)) expect(field.element.matches(':disabled')).toBe(true)
}

function expectKPIs(app: VueWrapper, values: typeof kpis) {
  expect(app.findAll(testID('kpi-card'))).toHaveLength(5)
  for (const [key, value] of Object.entries(values)) {
    expect(app.get(`[data-kpi="${key}"]`).text()).toMatch(new RegExp(`\\b${value}\\b`))
  }
}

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
  await app.get(unitRow(id)).trigger('dragstart', { dataTransfer })
  await app.get(targetSelector).trigger('dragover', { dataTransfer })
  await app.get(targetSelector).trigger('drop', { dataTransfer })
  await flushPromises()
}

function mockMoves(ids: readonly string[], conflictID?: string) {
  const records = ids.map(activeUnit)
  const countAt = (path: string) => records.filter(record => record.dir_path === path).length
  return mockBrowser(r => {
    const { url, method } = r
    if (method === 'GET' && url.pathname === routes.dirs) return json({ directories: [source, target].map(path => ({
      ...directory(path), active_unit_count: countAt(path),
    })), archived_unit_count: 0 })
    if (method === 'GET' && url.pathname === routes.detail) {
      const path = url.searchParams.get('path')
      if (path !== source && path !== target) return notFound()
      return json({ ...directory(path), can_read: true, effective_role: 'owner',
        units: records.filter(record => record.dir_path === path) })
    }
    if (method !== 'POST' || url.pathname !== routes.move) return
    const request = r.body as { unit_id: string; target_dir: string }
    const record = records.find(entry => entry.unit_id === request.unit_id)
    if (!record || request.target_dir !== target) return notFound()
    if (record.unit_id === conflictID) {
      return json({ error: { code: 'conflict', message: 'unit already exists in target directory' } }, 409)
    }
    const moved = record.dir_path !== target
    record.dir_path = target
    record.source_path = `active${target}/${record.unit_id}.nerv.hcl`
    return json({ unit_id: record.unit_id, dir_path: target, moved })
  })
}

type Point = [number, number]
const numberToken = /-?(?:\d+\.?\d*|\.\d+)(?:e[-+]?\d+)?/gi

// Read closed straight outlines; open and curved paths must not pass as polygons.
function closedOutlines(svg: SVGElement): Point[][] {
  const polygons = Array.from(svg.querySelectorAll('polygon[points]'), polygon => {
    const xy = polygon.getAttribute('points')!.match(numberToken)?.map(Number) ?? []
    return xy.flatMap((x, i): Point[] => i % 2 === 0 && i + 1 < xy.length ? [[x, xy[i + 1]!]] : [])
  })
  const paths = Array.from(svg.querySelectorAll('path[d]')).flatMap(path => {
    const data = path.getAttribute('d')!
    return (data.match(/[Mm][^Mm]*[Zz]/g) ?? []).flatMap(subpath => {
      const parts = subpath.match(/[MLHVZ]|-?(?:\d+\.?\d*|\.\d+)(?:e[-+]?\d+)?/gi) ?? []
      if (!/^[MLHVZ\d.,\s+-]+$/i.test(subpath.replace(numberToken, '0'))) return []
      const points: Point[] = []
      let command = ''
      let x = 0
      let y = 0
      for (let i = 0; i < parts.length;) {
        const part = parts[i]!
        if (/^[a-z]$/i.test(part)) {
          command = part
          i++
          if (command.toUpperCase() === 'Z') break
        }
        const relative = command === command.toLowerCase()
        if (command.toUpperCase() !== 'V') x = (relative ? x : 0) + Number(parts[i++])
        if (command.toUpperCase() !== 'H') y = (relative ? y : 0) + Number(parts[i++])
        points.push([x, y])
        if (command === 'M' || command === 'm') command = relative ? 'l' : 'L'
      }
      return points.length >= 3 && points.every(point => point.every(Number.isFinite)) ? [points] : []
    })
  })
  return [...polygons, ...paths].map(points => points.length > 1 && String(points[0]) === String(points.at(-1))
    ? points.slice(0, -1) : points)
}

function matchesOutline(points: Point[], expected: Point[]) {
  return points.length === expected.length && [points, points.slice().reverse()].some(order =>
    order.some((_, start) => expected.every((point, i) => String(point) === String(order[(start + i) % order.length]))))
}

function bounds(points: Point[]) {
  const xs = points.map(([x]) => x), ys = points.map(([, y]) => y)
  return [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)] as const
}

function expectNoRadiusOrGlow(element: Element) {
  for (const el of [element, ...element.querySelectorAll('*')]) {
    const css = getComputedStyle(el)
    for (const radius of [css.borderRadius, css.borderTopLeftRadius, css.borderTopRightRadius,
      css.borderBottomLeftRadius, css.borderBottomRightRadius]) {
      expect(radius).toMatch(/^(?:0(?:px|%)?(?:[ /]+|$))*$/)
    }
    expect(css.boxShadow).toMatch(/^(?:none)?$/)
    expect(css.textShadow).toMatch(/^(?:none)?$/)
    expect(`${css.filter} ${el.getAttribute('filter') ?? ''}`).not.toMatch(/drop-shadow|url\(/)
  }
}

function expectFourCorners(element: Element) {
  for (const [y, x, oppositeY, oppositeX] of [
    ['top', 'left', 'bottom', 'right'], ['top', 'right', 'bottom', 'left'],
    ['bottom', 'left', 'top', 'right'], ['bottom', 'right', 'top', 'left'],
  ]) {
    // happy-dom does not expose pseudo-element styles; the reticle has four measurable decorative elements.
    const corner = element.querySelectorAll(`[data-reticle-corner="${y}-${x}"]`)
    expect(corner).toHaveLength(1)
    const css = getComputedStyle(corner[0]!)
    expect(css.position).toBe('absolute')
    expect(parseFloat(css.width)).toBeGreaterThan(0)
    expect(parseFloat(css.height)).toBeGreaterThan(0)
    expect(css.display).not.toBe('none')
    expect(css.visibility).not.toBe('hidden')
    expect(Number(css.opacity || 1)).toBeGreaterThan(0)
    for (const side of [y, x]) {
      expect(Math.abs(parseFloat(css.getPropertyValue(side)))).toBeLessThanOrEqual(4)
      expect(parseFloat(css.getPropertyValue(`border-${side}-width`))).toBeGreaterThan(0)
      expect(css.getPropertyValue(`border-${side}-style`)).toBe('solid')
      expect(css.getPropertyValue(`border-${side}-color`)).not.toMatch(/^(?:|transparent|rgba\(.*?,\s*0\))$/)
    }
    for (const side of [oppositeY, oppositeX]) {
      const width = parseFloat(css.getPropertyValue(`border-${side}-width`)) || 0
      if (width > 0) expect(css.getPropertyValue(`border-${side}-style`)).toMatch(/^(?:none|hidden)$/)
    }
  }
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

  it('renders all seven distinct hard edge glyphs and instance badges', () => {
    const kinds = ['signal', 'gate', 'timeout', 'neuron', 'judge', 'task', 'reflex'] as const
    const rendered = kinds.map(kind => {
      const glyph = mount(PrimitiveGlyph, { props: { kind, badgeCount: 3 } })
      const svg = glyph.get<SVGElement>('svg')
      expect(svg.attributes('shape-rendering')).toBe('geometricPrecision')
      expect(svg.text()).toMatch(/×\s*3/)
      return svg.element
    })
    const geometry = ['d', 'points', 'x', 'y', 'width', 'height', 'x1', 'y1', 'x2', 'y2', 'cx', 'cy', 'r']
    const shapes = rendered.map(svg => Array.from(svg.querySelectorAll('path,polygon,polyline,line,rect,circle'), el =>
      [el.localName, ...geometry.map(attr => el.getAttribute(attr)?.match(/[a-z]|-?(?:\d+\.?\d*|\.\d+)/gi)?.join(' '))].join('|'),
    ).sort().join(';'))
    expect(shapes.every(Boolean)).toBe(true)
    expect(new Set(shapes).size).toBe(kinds.length)
    for (const svg of rendered) {
      for (const outline of closedOutlines(svg)) expect(outline.length).toBeLessThanOrEqual(6)
    }
    const [signal, gate, timeout, , judge] = rendered
    const arcs = Array.from(signal!.querySelectorAll('path')).flatMap(p => p.getAttribute('d')?.match(/[Aa]/g) ?? [])
    expect(arcs).toHaveLength(2)
    expect(closedOutlines(gate!).some(points => matchesOutline(points,
      [[6, 6], [34, 6], [46, 20], [34, 34], [6, 34]]))).toBe(true)
    expect(closedOutlines(judge!).some(points => {
      const [left, right, top, bottom] = bounds(points)
      const cx = (left + right) / 2, cy = (top + bottom) / 2
      return left < right && top < bottom && matchesOutline(points, [[cx, top], [right, cy], [cx, bottom], [left, cy]])
    })).toBe(true)
    const hourglass = closedOutlines(timeout!)
    const [left, right, top, bottom] = bounds(hourglass.flat())
    const waist: Point = [(left + right) / 2, (top + bottom) / 2]
    const upper: Point[] = [[left, top], [right, top], waist]
    const lower: Point[] = [[right, bottom], [left, bottom], waist]
    expect(left < right && top < bottom).toBe(true)
    expect(hourglass.some(points => matchesOutline(points, [...upper, ...lower]))
      || (hourglass.some(points => matchesOutline(points, upper)) && hourglass.some(points => matchesOutline(points, lower)))).toBe(true)
  })

  it('cooldown decoration and nib lock appear only in their respective states', async () => {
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

  it('HUD uses approved palette, hard edges, readable weights and reduced motion', async () => {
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
    const activeKPI = app.get('[data-kpi="active_units"]')
    const selected = row(app, 'expired-sla')
    await selected.trigger('click')
    expectFourCorners(selected.element)
    for (const [radarRow, palette] of [[selected, /^(?:rgb\(223, 123, 126\)|rgb\(158, 62, 66\)|#df7b7e|#9e3e42)$/i],
      [row(app, 'cool-off'), /^(?:rgb\(223, 181, 100\)|rgb\(154, 120, 56\)|#dfb564|#9a7838)$/i]] as const) {
      const badge = radarRow.get(testID('radar-status'))
      expect(badge.isVisible()).toBe(true)
      const accent = getComputedStyle(badge.element)
      expect([accent.color, accent.borderLeftColor, accent.backgroundColor].some(color => palette.test(color))).toBe(true)
      expectNoRadiusOrGlow(radarRow.element)
    }
    expectNoRadiusOrGlow(activeKPI.element)
    const inspector = app.get(testID('inspector'))
    expect(getComputedStyle(inspector.element).width).toBe('360px')
    expect(['absolute', 'fixed']).not.toContain(getComputedStyle(inspector.element).position)
    const drawer = app.get(testID('pulse-drawer'))
    expect(getComputedStyle(drawer.element).height).toBe('34px')
    await click(app, testID('pulse-toggle'))
    expect(getComputedStyle(drawer.element).height).toBe('176px')
    for (const element of [header.element, inspector.element, drawer.element]) expectNoRadiusOrGlow(element)
  })

  it('waits for whoami, prompts on 401 and reconnects with the Bearer query only after success', async () => {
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

  it('distinguishes a 404 from a 403 and omits act-as headers unless allowed', async () => {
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

  it('switching to agent replaces REST/WS credentials, clears private search and recovers root', async () => {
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
          const readable = agent ? radarItems.filter(item => item.dir_path === source) : [...radarItems, privateItem]
          return json({ kpis, in_flight: readable.filter(item => scope === '/' || item.dir_path === scope) })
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

  it('indexes all four workspace names and opens a route locally with no readable results', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) return json({ directories: [], archived_unit_count: 0 })
      if (r.url.pathname === routes.overview) return json({ kpis: emptyKPIs, in_flight: [] })
    })
    const app = await open()
    expect(wire.calls(routes.dirs).length).toBeGreaterThan(0)
    expect(wire.calls(routes.overview).length).toBeGreaterThan(0)
    const before = wire.requests.length
    await app.trigger('keydown', { key: 'k', metaKey: true })
    const input = app.get(testID('search-input'))
    const searchResult = (label: string) => app.get(testID('search-results')).findAll('a,button,[role="option"]')
      .find(entry => entry.isVisible() && entry.text().includes(label))
    for (const label of ['神经总览', '反射拓扑', '动作与裁决', '托管神经与目录']) {
      await input.setValue(label)
      await vi.advanceTimersByTimeAsync(1_000)
      await flushPromises()
      expect(searchResult(label)).toBeDefined()
      expect(wire.requests.slice(before)).toEqual([])
    }
    await searchResult('托管神经与目录')!.trigger('click')
    await flushPromises()
    expect(router.currentRoute.value.path).toBe('/directories')
    const routeReads = new Map<string, string[]>([[routes.who, []], [routes.dirs, []],
      [routes.overview, ['dir', 'limit']], [routes.detail, ['path']]])
    for (const { method, url } of wire.requests.slice(before)) {
      const params = routeReads.get(url.pathname)
      expect(method).toBe('GET')
      expect(params).toBeDefined()
      expect([...url.searchParams.keys()].every(key => params!.includes(key))).toBe(true)
    }
  })

  it('a delayed response and socket frame from the old identity cannot refill the new HUD', async () => {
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
    old.open()
    await actAsAgent(app)
    stale.resolve(json({ directories: [directory(vault, true, true, 'private', true)], archived_unit_count: 28 }))
    old.receive(1, 'old-identity-frame', vault)
    await click(app, testID('pulse-toggle'))
    expect(app.get(testID('pulse-drawer')).text()).not.toContain('old-identity-frame')
    expect(app.find(dir(vault)).exists()).toBe(false)
    expect(app.find(dir(source)).exists()).toBe(true)
  })

  it('overview recovers from a 404 for the selected directory without an identity switch', async () => {
    const wire = mockBrowser(r => r.url.pathname === routes.overview && r.url.searchParams.get('dir') === vault
      ? notFound() : undefined)
    const app = await open()
    await row(app, 'await-checks', resourceKey).trigger('click')
    expect(app.get(testID('inspector')).text()).toContain('independent-review')
    await click(app, dir(vault))
    const scopes = wire.calls(routes.overview).map(r => r.url.searchParams.get('dir'))
    expect(scopes.slice(-2)).toEqual([vault, '/'])
    expect(app.text()).not.toContain('independent-review')
    expect(row(app, 'await-checks', resourceKey).isVisible()).toBe(true)
  })

  it('debounces pulse refreshes and displays only the most recent 100 frames', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    const wire = mockBrowser()
    const app = await open()
    const baseline = wire.calls(routes.overview).length
    expect(baseline).toBeGreaterThan(0)
    const socket = BrowserSocket.connections[0]!
    socket.open()
    socket.receive(1) // t=0
    await vi.advanceTimersByTimeAsync(200)
    expect(wire.calls(routes.overview)).toHaveLength(baseline)
    for (let seq = 2; seq <= 103; seq++) socket.receive(seq) // t=200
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

  it('reconnects with exponential backoff capped at eight seconds', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    mockBrowser()
    await open()
    expect(BrowserSocket.connections).toHaveLength(1)
    for (const [attempt, delay] of [1000, 2000, 4000, 8000, 8000].entries()) {
      BrowserSocket.connections.at(-1)!.networkClose()
      await vi.advanceTimersByTimeAsync(delay - 1)
      expect(BrowserSocket.connections).toHaveLength(attempt + 1)
      await vi.advanceTimersByTimeAsync(1)
      expect(BrowserSocket.connections).toHaveLength(attempt + 2)
    }
  })

  it('cancels a queued reconnect on act-as and opens only the authorized replacement', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    const identity = deferred<Response>()
    const wire = mockBrowser(r => r.url.pathname === routes.who && r.headers.get('X-Nerv-Act-As-ID') === 'bot-1'
      ? identity.promise : undefined)
    const app = await open()
    expect(BrowserSocket.connections).toHaveLength(1)
    const old = BrowserSocket.connections[0]!
    old.open()
    old.networkClose()
    expect(old.close).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(400)
    await actAsAgent(app)
    expect(wire.calls(routes.who).at(-1)?.headers.get('X-Nerv-Act-As-ID')).toBe('bot-1')
    expect(BrowserSocket.connections).toEqual([old])
    identity.resolve(json(whoami(true, true, 'agent', 'bot-1')))
    await flushPromises()
    expect(BrowserSocket.connections).toHaveLength(2)
    const replacement = BrowserSocket.connections[1]!
    expect(Object.fromEntries(replacement.url.searchParams)).toEqual({ act_as_type: 'agent', act_as_id: 'bot-1' })
    replacement.open()
    await vi.advanceTimersByTimeAsync(1_000) // cross the old connection's 1s deadline
    expect(BrowserSocket.connections).toEqual([old, replacement])
    expect(replacement.close).not.toHaveBeenCalled()
  })

  it('unmount cancels a queued reconnect without opening another socket', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    mockBrowser()
    const app = await open()
    expect(BrowserSocket.connections).toHaveLength(1)
    const old = BrowserSocket.connections[0]!
    old.open()
    old.networkClose()
    await vi.advanceTimersByTimeAsync(999)
    expect(BrowserSocket.connections).toEqual([old])
    app.unmount()
    await vi.advanceTimersByTimeAsync(8_000)
    expect(BrowserSocket.connections).toEqual([old])
  })

  it('renders all KPI values, prioritizes radar rows and inspects slot, timeout and cooldown data', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date(fixedTime))
    mockBrowser()
    const app = await open()
    expectKPIs(app, kpis)
    expect(radarKeys(app)).toEqual([
      [unitID, resourceKey], ['expired-sla', 'run/expired-sla'], ['check-receipt', 'run/check-receipt'],
      ['cool-off', 'run/cool-off'], ['armed-sla', 'run/armed-sla'], ['await-checks', resourceKey], [unitID, secondResourceKey],
    ])
    expect(row(app, unitID, resourceKey).text()).toMatch(/MANUAL_REVIEW|待人工裁决/)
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
    await row(app, 'await-checks', resourceKey).trigger('click')
    expect(inspect.text()).toContain('independent-review')
    expect(inspect.text()).toMatch(/3\s*\/\s*4/)
    for (const { key, missing, filled, total } of releaseInstances) {
      await row(app, unitID, key).trigger('click')
      const inspector = app.get(testID('inspector'))
      expect(inspector.text()).toContain(missing)
      expect(inspector.text()).not.toContain('independent-review')
      expect(inspector.text()).not.toContain(releaseInstances.find(item => item.key !== key)!.missing)
      expect(inspector.text()).toMatch(new RegExp(`${filled}\\s*\\/\\s*${total}`))
      await click(app, `${testID('inspector')} a[href^="/topology?"]`)
      expect(router.currentRoute.value.path).toBe('/topology')
      expect(router.currentRoute.value.query).toEqual({ unit: unitID, instance: key })
      await router.push('/')
      await flushPromises()
    }
  })

  it('selecting a readable directory scopes the radar and all five KPIs', async () => {
    const wire = mockBrowser()
    const app = await open()
    const rootRows = radarKeys(app)
    expect(rootRows).toHaveLength(radarItems.length)
    expectKPIs(app, kpis)
    await click(app, dir(target))
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe(target)
    expect(radarKeys(app)).toEqual([['check-receipt', 'run/check-receipt']])
    expectKPIs(app, targetKPIs)
    await click(app, dir('/'))
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe('/')
    expect(radarKeys(app)).toEqual(rootRows)
    expectKPIs(app, kpis)
  })

  it.each([
    ['item false overrides directory true', false, true, false],
    ['directory true is used when the item omits permission', undefined, true, true],
    ['directory false keeps a Viewer read only', undefined, false, false],
    ['missing directory permission fails closed', undefined, undefined, false],
    ['item true overrides directory false', true, false, true],
  ] as const)('revoke visibility: %s', async (_, itemPermission, directoryPermission, visible) => {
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
    expect(wire.writes()).toEqual([])
  })

  it('revoke submits only with exact unit ID and a four character trimmed audit reason', async () => {
    let revoked = false
    const wire = mockBrowser(r => {
      if (r.method === 'POST' && r.url.pathname === revoke) {
        revoked = true
        return json({ unit_id: unitID, status: 'ARCHIVED', reason: 'stop' })
      }
      if (revoked && r.url.pathname === routes.overview) return json({
        kpis: { ...kpis, active_units: 16, in_flight_instances: 9 },
        in_flight: radarItems.filter(item => item.unit_id !== unitID),
      })
    })
    const app = await open()
    await row(app, unitID, resourceKey).trigger('click')
    await click(app, testID('revoke-open'))
    const dialog = app.get(`${testID('revoke-dialog')}[role="dialog"]`)
    const form = dialog.get('form')
    const submit = dialog.get<HTMLButtonElement>('button[type="submit"]')
    const confirm = dialog.get('[name="confirm_unit_id"]')
    const reason = dialog.get('[name="reason"]')
    for (const [id, text] of [[`${unitID} `, 'stop'], ['release-43', 'stop'], [unitID, 'abc'],
      [unitID.toUpperCase(), 'stop'], [unitID, ' x  '], [unitID, '   ']]) {
      await confirm.setValue(id)
      await reason.setValue(text)
      expect(submit.element.disabled).toBe(true)
      await form.trigger('submit')
      await flushPromises()
      expect(wire.writes()).toEqual([])
    }
    await confirm.setValue(unitID)
    await reason.setValue('stop')
    expect(submit.element.disabled).toBe(false)
    await form.trigger('submit')
    await flushPromises()
    expect(wire.writes().map(r => [r.method, `${r.url.pathname}${r.url.search}`, r.body])).toEqual([
      ['POST', revoke, { confirm_unit_id: unitID, reason: 'stop' }],
    ])
    expect(app.find(testID('revoke-dialog')).exists()).toBe(false)
    expect(app.findAll(`${testID('radar-row')}${unit(unitID)}`)).toHaveLength(0)
  })

  it('opens four workspace tabs and keeps Viewer grants and settings read only', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) return json({ directories: [directory(source, false)], archived_unit_count: 0 })
      if (r.url.pathname === routes.detail && r.url.searchParams.get('path') === source) {
        return json({ ...directory(source, false), can_read: true, effective_role: 'viewer', units })
      }
      if (r.url.pathname === routes.grants || r.url.pathname === routes.settings) return forbidden()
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
      const panel = app.get('[role="tabpanel"]')
      expect(panel.text()).toContain('需要目录 Owner 治理权限')
      expectNonEditable(panel)
      for (const form of panel.findAll('form')) await form.trigger('submit')
      await flushPromises()
      expect(wire.writes()).toEqual([])
    }
    await click(app, tab('settings'))
    const form = app.get('[role="tabpanel"]')
    expect(form.findAll<HTMLInputElement | HTMLSelectElement>('input, select').every(el => el.element.disabled)).toBe(true)
    expect(form.find('[type="submit"]:enabled').exists()).toBe(false)
    expect(wire.calls(routes.grants)).toHaveLength(0)
    expect(wire.writes()).toEqual([])
  })

  it('Owner can add a typed Agent grant without changing the same-ID human or inherited grant', async () => {
    const human = { principal_type: 'user', principal_id: 'ci-owner', role: 'owner', dir_path: source, created_at: fixedTime }
    const agent = { principal_type: 'agent', principal_id: 'ci-owner', role: 'viewer' }
    const direct = [human]
    const inherited = [{ principal_type: 'user', principal_id: 'ops-reader', role: 'viewer', source_dir: '/ops', dir_path: '/ops' },
      { principal_type: 'agent', principal_id: 'ci-owner', role: 'operator', source_dir: '/ops', dir_path: '/ops' }]
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.grants) return
      if (r.url.searchParams.get('path') !== source) return notFound()
      if (r.method === 'GET') return json({ path: source, fenced_at: '/ops', vault_fence: false, direct, inherited })
      if (r.method === 'PUT') {
        const payload = r.body as typeof agent
        if (payload.principal_type !== 'agent' || payload.principal_id !== 'ci-owner' || payload.role !== 'viewer') {
          return json({ error: { code: 'invalid_argument', message: 'invalid request' } }, 400)
        }
        const grant = { ...payload, dir_path: source, created_at: fixedTime }
        direct.push(grant)
        return json(grant)
      }
    })
    const app = await open('/directories')
    await click(app, dir(source))
    await click(app, tab('humans'))
    const getPanel = () => app.get('[role="tabpanel"]')
    const humanRow = grantRow('user', 'ci-owner', 'direct')
    const inheritedAgent = grantRow('agent', 'ci-owner', 'inherited')
    const directAgent = grantRow('agent', 'ci-owner', 'direct')
    const expectHuman = () => {
      const member = getPanel().get(humanRow)
      expect(member.text()).toContain('ci-owner')
      expectGrantRole(member, 'owner')
      expect(member.text()).toContain('直授') // direct source is the selected directory
      expect(getPanel().find(inheritedAgent).exists()).toBe(false)
      expect(getPanel().find(directAgent).exists()).toBe(false)
    }
    expectHuman()
    const reader = getPanel().get(grantRow('user', 'ops-reader', 'inherited'))
    expectGrantRole(reader, 'viewer')
    expect(reader.text()).toContain('继承')
    expect(reader.text()).toContain('/ops')
    expect(getPanel().text()).toMatch(/截断/)
    expect(getPanel().get('select[name="role"]').findAll('option').map(o => o.element.value)).toContain('owner')
    expect(wire.calls(routes.grants).some(r => r.url.searchParams.get('path') === source)).toBe(true)
    await click(app, tab('agents'))
    const expectInheritedAgent = () => {
      const member = getPanel().get(inheritedAgent)
      expect(member.text()).toContain('ci-owner')
      expectGrantRole(member, 'operator')
      expect(member.text()).toContain('继承')
      expect(member.text()).toMatch(/\/ops(?![\w/-])/)
      expectNonEditable(member)
    }
    expectInheritedAgent()
    expect(getPanel().find(humanRow).exists()).toBe(false)
    expect(getPanel().find(directAgent).exists()).toBe(false)
    expect(getPanel().text()).not.toContain('ops-reader')
    const form = getPanel().get(`form${testID('grant-form')}`)
    const select = form.get('select[name="role"]')
    expect(select.findAll('option').map(o => o.element.value).filter(Boolean).sort()).toEqual(['operator', 'viewer'])
    await form.get('input[name="principal_id"]').setValue('ci-owner')
    await select.setValue('viewer')
    expect(form.get<HTMLButtonElement>('button[type="submit"]').element.disabled).toBe(false)
    await form.trigger('submit')
    await flushPromises()
    expect(wire.writes().map(r => [r.method, r.url.pathname, [...r.url.searchParams], r.body])).toEqual([
      ['PUT', routes.grants, [['path', source]], agent],
    ])
    const added = getPanel().get(directAgent)
    expect(added.text()).toContain('直授')
    expectGrantRole(added, 'viewer')
    expectInheritedAgent()
    await click(app, tab('humans'))
    expectHuman()
  })

  it('a late Owner grants response cannot populate a readable directory after switching to Viewer', async () => {
    const pending = deferred<Response>()
    const isViewer = (r: WireRequest) => r.headers.get('X-Nerv-Act-As-Type') === 'agent'
      && r.headers.get('X-Nerv-Act-As-ID') === 'bot-1'
    const wire = mockBrowser(r => {
      const viewer = isViewer(r)
      if (r.url.pathname === routes.who && viewer) return json(whoami(true, true, 'agent', 'bot-1'))
      if (r.url.pathname === routes.dirs) return json({ directories: [directory(source, !viewer)], archived_unit_count: 0 })
      if (r.url.pathname === routes.detail && r.url.searchParams.get('path') === source) {
        return json({ ...directory(source, !viewer), can_read: true, effective_role: viewer ? 'viewer' : 'owner', units })
      }
      if (r.url.pathname === routes.grants) return r.method === 'GET' && !viewer ? pending.promise : forbidden()
    })
    const app = await open('/directories')
    await click(app, dir(source))
    await click(app, tab('humans'))
    expect(wire.calls(routes.grants).some(r => !isViewer(r) && r.url.searchParams.get('path') === source)).toBe(true)
    const boundary = wire.requests.length
    await actAsAgent(app)
    await click(app, dir(source))
    await click(app, tab('humans'))
    expect(router.currentRoute.value.path).toBe('/directories')
    expect(wire.calls(routes.dirs).some(isViewer)).toBe(true)
    expect(wire.calls(routes.detail).some(r => isViewer(r) && r.url.searchParams.get('path') === source)).toBe(true)
    const expectViewerPanel = () => {
      const panel = app.get('[role="tabpanel"]')
      expect(panel.text()).toContain('需要目录 Owner 治理权限')
      expect(panel.text()).not.toContain('private-member')
      expect(panel.find(grantRow('user', 'private-member', 'direct')).exists()).toBe(false)
      expectNonEditable(panel)
      expect(wire.requests.slice(boundary).filter(r => r.url.pathname === routes.grants)).toEqual([])
      expect(wire.writes()).toEqual([])
    }
    expectViewerPanel()
    pending.resolve(json({ path: source, vault_fence: false, inherited: [],
      direct: [{ dir_path: source, principal_type: 'user', principal_id: 'private-member', role: 'owner' }] }))
    await flushPromises()
    expectViewerPanel()
  })

  it('applies Owner visibility and VaultFence settings through the encoded directory path', async () => {
    let settings = { visibility: 'public', vault_fence: false }
    const targetDirectory = () => directory(target, true, true, settings.visibility, settings.vault_fence)
    const wire = mockBrowser(r => {
      const path = r.url.searchParams.get('path')
      if (r.url.pathname === routes.settings && r.method === 'PATCH') {
        if (path !== target) return notFound()
        settings = r.body as typeof settings
        return json({ path, ...settings, created_at: fixedTime, updated_at: fixedTime })
      }
      if (r.url.pathname === routes.dirs) return json({
        directories: [directory(source), targetDirectory()], archived_unit_count: 0,
      })
      if (r.url.pathname === routes.detail && path === target) return json({
        ...targetDirectory(), can_read: true, effective_role: 'owner', units: [],
      })
    })
    const app = await open('/directories')
    await click(app, dir(target))
    await click(app, tab('settings'))
    const panel = app.get('[role="tabpanel"]')
    const visibility = panel.get<HTMLSelectElement>('select[name="visibility"]')
    expect(visibility.element.value).toBe('public')
    expect(app.get(dir(target)).find(testID('directory-lock')).exists()).toBe(false)
    expect(visibility.findAll('option').map(o => o.element.value).filter(Boolean).sort()).toEqual(['internal', 'private', 'public'])
    await visibility.setValue('private')
    await panel.get('input[type="checkbox"][name="vault_fence"]').setValue(true)
    await panel.get('form').trigger('submit')
    await flushPromises()
    expect(wire.writes().map(r => [r.method, r.url.pathname, [...r.url.searchParams], r.body])).toEqual([
      ['PATCH', routes.settings, [['path', target]], { visibility: 'private', vault_fence: true }],
    ])
    expect(app.get(dir(target)).get(testID('directory-lock')).isVisible()).toBe(true)
    await click(app, dir(source))
    await click(app, dir(target))
    await click(app, tab('settings'))
    const saved = app.get('[role="tabpanel"]')
    expect(saved.get<HTMLSelectElement>('select[name="visibility"]').element.value).toBe('private')
    expect(saved.get<HTMLInputElement>('input[type="checkbox"][name="vault_fence"]').element.checked).toBe(true)
  })

  it('stale directory detail 404 realigns to the first readable directory or the empty state', async () => {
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

  it('marks a private directory and an independently fenced directory with locks', async () => {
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

  it('uses a read only archive count and rejects drops on the archive and Viewer destinations', async () => {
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

  it.each([
    ['single', undefined, [unitID], [unitID]],
    ['Ctrl', { ctrlKey: true }, ['first', 'third'], ['first', 'third']],
    ['Shift', { shiftKey: true }, ['first', 'second', 'third', 'fourth'], ['first', 'second', 'third']],
  ] as const)('%s drag moves only selected units and projects each result', async (_, modifier, initial, selected) => {
    const conflict = modifier ? 'third' : undefined
    const wire = mockMoves(initial, conflict)
    const app = await open('/directories')
    await click(app, dir(target))
    expect(unitIDs(app)).toEqual([])
    await click(app, dir(source))
    expect(unitIDs(app)).toEqual([...initial])
    const first = selected[0]
    await click(app, unitRow(first))
    if (modifier) await click(app, unitRow('third'), modifier)
    expect(wire.writes()).toEqual([])
    await drag(app, first, dir(target))
    const writes = wire.writes()
    expect(writes).toHaveLength(selected.length)
    for (const request of writes) expect(request.headers.get('Content-Type')).toMatch(/^application\/json\b/)
    expect(writes.map(r => [r.method, r.url.pathname, r.url.search, r.body])).toEqual(expect.arrayContaining(
      selected.map(id => ['POST', routes.move, '', { unit_id: id, target_dir: target }]),
    ))
    const moved: readonly string[] = selected.filter(id => id !== conflict)
    const retained = initial.filter(id => !moved.includes(id))
    expect(app.get('[role="status"]').text()).toMatch(new RegExp(`成功\\s*${moved.length}`))
    if (conflict) expect(app.get('[role="status"]').text()).toMatch(/失败\s*1/)
    await click(app, dir(source))
    expect(unitIDs(app).sort()).toEqual([...retained].sort())
    await click(app, dir(target))
    expect(unitIDs(app).sort()).toEqual([...moved].sort())
    await click(app, dir(source))
    expect(unitIDs(app).sort()).toEqual([...retained].sort())
  })

  it('AUTH-EPOCH-401: a delayed 401 from a superseded Bearer session cannot open the token dialog', async () => {
    const expiredWhoami = deferred<Response>()
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.who) return
      const authorization = r.headers.get('Authorization')
      if (authorization === 'Bearer expired-token') return expiredWhoami.promise
      if (authorization === 'Bearer valid-token') return json(whoami(false, false, 'agent', 'token-agent'))
      return unauthorized()
    })
    const app = await open()
    const dialog = app.get(`${testID('token-dialog')}[role="dialog"]`)
    await dialog.get('input[type="password"]').setValue('expired-token')
    await dialog.get('form').trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.who).at(-1)?.headers.get('Authorization')).toBe('Bearer expired-token')
    expect(app.find(testID('token-dialog')).exists()).toBe(true)

    await dialog.get('input[type="password"]').setValue('valid-token')
    await dialog.get('form').trigger('submit')
    await flushPromises()
    expect(app.find(testID('token-dialog')).exists()).toBe(false)
    expect(BrowserSocket.connections).toHaveLength(1)
    const replacement = BrowserSocket.connections[0]!
    expect([...replacement.url.searchParams]).toEqual([['token', 'valid-token']])
    replacement.open()

    expiredWhoami.resolve(unauthorized())
    await flushPromises()

    expect(app.find(testID('token-dialog')).exists()).toBe(false)
    expect(sessionState.authRequired).toBe(false)
    expect(replacement.close).not.toHaveBeenCalled()
    expect(replacement.readyState).toBe(BrowserSocket.OPEN)
    replacement.receive(1, 'valid-session-pulse')
    await click(app, testID('pulse-toggle'))
    expect(app.get(testID('pulse-drawer')).text()).toContain('valid-session-pulse')
    await click(app, dir(target))
    expect(wire.calls(routes.overview).at(-1)?.headers.get('Authorization')).toBe('Bearer valid-token')
    expect(radarKeys(app)).toEqual([['check-receipt', 'run/check-receipt']])
  })

  it('AUTH-OWNER-RECOVERY: a stored rejected token can recover local Owner on a dev backend', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.who) return
      return r.headers.get('Authorization') ? unauthorized() : json(whoami())
    })
    window.localStorage.setItem('nerv.bearerToken', 'stale-token')
    const app = await open()
    expect(app.find(testID('token-dialog')).exists()).toBe(true)
    expect(wire.calls(routes.who)[0]?.headers.get('Authorization')).toBe('Bearer stale-token')
    expect(BrowserSocket.connections).toHaveLength(0)

    await click(app, '[data-testid="token-dev-owner"]')
    expect(window.localStorage.getItem('nerv.bearerToken')).toBeNull()
    expect(authState.mode).toBe('dev_owner')
    expect(wire.calls(routes.who).at(-1)?.headers.has('Authorization')).toBe(false)
    expect(app.find(testID('token-dialog')).exists()).toBe(false)
    expect(BrowserSocket.connections).toHaveLength(1)
    expect(BrowserSocket.connections[0]!.url.search).toBe('')
    expect(app.find(dir(source)).exists()).toBe(true)
  })

  it('AUTH-OWNER-RECOVERY: a non-dev backend leaves the token prompt open and opens no socket', async () => {
    const wire = mockBrowser(r => r.url.pathname === routes.who ? unauthorized() : undefined)
    window.localStorage.setItem('nerv.bearerToken', 'stale-token')
    const app = await open()
    expect(app.find(testID('token-dialog')).exists()).toBe(true)
    await click(app, '[data-testid="token-dev-owner"]')
    expect(window.localStorage.getItem('nerv.bearerToken')).toBeNull()
    expect(wire.calls(routes.who).at(-1)?.headers.has('Authorization')).toBe(false)
    expect(app.find(testID('token-dialog')).exists()).toBe(true)
    expect(BrowserSocket.connections).toHaveLength(0)
  })

  it('SEARCH-GLOBAL: Cmd+K works from idle focus and keeps the root instance index across scopes', async () => {
    const wire = mockBrowser()
    const app = await open('/actions')
    ;(document.activeElement as HTMLElement | null)?.blur?.()
    window.dispatchEvent(new KeyboardEvent('keydown', { key: 'k', metaKey: true, bubbles: true, cancelable: true }))
    await flushPromises()
    expect(app.find(testID('search-overlay')).exists()).toBe(true)
    const input = app.get(testID('search-input'))
    expect(document.activeElement).toBe(input.element)

    const beforeTyping = wire.requests.length
    await input.setValue('ci')
    expect(app.get(testID('search-results')).text()).toContain('/ops/ci')
    expect(app.get(testID('search-results')).text()).toContain('await-checks')
    expect(wire.requests).toHaveLength(beforeTyping)

    await input.trigger('keydown', { key: 'Escape' })
    await flushPromises()
    expect(app.find(testID('search-overlay')).exists()).toBe(false)

    await router.push('/')
    await flushPromises()
    await click(app, dir(target))
    expect(radarKeys(app)).toEqual([['check-receipt', 'run/check-receipt']])

    const beforeGlobal = wire.requests.length
    window.dispatchEvent(new KeyboardEvent('keydown', { key: 'k', metaKey: true, bubbles: true, cancelable: true }))
    await flushPromises()
    await app.get(testID('search-input')).setValue('await-checks')
    expect(app.get(testID('search-results')).text()).toContain('await-checks')
    expect(wire.requests).toHaveLength(beforeGlobal)
  })

  it('OVERVIEW-SCOPE-RACE: a delayed 200 from an obsolete directory cannot overwrite the newer scope', async () => {
    const stale = deferred<Response>()
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.overview) return
      const scope = r.url.searchParams.get('dir') ?? '/'
      if (scope === source) return stale.promise
      if (scope === target) return json({ kpis: targetKPIs, in_flight: [radar('check-receipt', 4, { dir_path: target })] })
    })
    const app = await open()
    await click(app, dir(source))
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe(source)
    expect(app.findAll(testID('radar-row'))).toHaveLength(0)
    await click(app, dir(target))
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    expectKPIs(app, targetKPIs)
    expect(radarKeys(app)).toEqual([['check-receipt', 'run/check-receipt']])

    stale.resolve(json({ kpis: { ...kpis, active_units: 99 }, in_flight: [radar('stale-row', 9)] }))
    await flushPromises()
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    expectKPIs(app, targetKPIs)
    expect(radarKeys(app)).toEqual([['check-receipt', 'run/check-receipt']])
  })

  it('OVERVIEW-SCOPE-RACE: an obsolete 404 cannot reset the newer scope to root', async () => {
    const stale = deferred<Response>()
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.overview) return
      const scope = r.url.searchParams.get('dir') ?? '/'
      if (scope === source) return stale.promise
      if (scope === target) return json({ kpis: targetKPIs, in_flight: [radar('check-receipt', 4, { dir_path: target })] })
    })
    const app = await open()
    await click(app, dir(source))
    await click(app, dir(target))
    const rootReads = wire.calls(routes.overview).filter(r => (r.url.searchParams.get('dir') ?? '/') === '/').length

    stale.resolve(notFound())
    await flushPromises()
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe(target)
    expectKPIs(app, targetKPIs)
    expect(radarKeys(app)).toEqual([['check-receipt', 'run/check-receipt']])
    expect(wire.calls(routes.overview).filter(r => (r.url.searchParams.get('dir') ?? '/') === '/')).toHaveLength(rootReads)
  })

  it('OVERVIEW-LIVE-INSPECTOR: countdowns tick and pulse snapshots reconcile selection and revoke eligibility', async () => {
    vi.useFakeTimers({ toFake: ['Date', 'setInterval', 'clearInterval', 'setTimeout', 'clearTimeout'] })
    vi.setSystemTime(new Date(fixedTime))
    let snapshot = {
      kpis: { ...emptyKPIs, active_units: 1, in_flight_instances: 1 },
      in_flight: [radar('live-row', 2, { can_operate: true, timeout_state: { phase: 'ARMED', remaining_ms: 5000 } })],
    }
    const wire = mockBrowser(r => r.url.pathname === routes.overview ? json(snapshot) : undefined)
    const app = await open()
    const socket = BrowserSocket.connections[0]!
    socket.open()
    await click(app, `${testID('radar-row')}${unit('live-row')}`)
    expect(row(app, 'live-row').get(testID('radar-status')).text()).toMatch(/ARMED\s+00:05/)
    expect(app.get(testID('inspector')).text()).toContain('00:05')

    await vi.advanceTimersByTimeAsync(1000)
    await flushPromises()
    expect(row(app, 'live-row').get(testID('radar-status')).text()).toMatch(/ARMED\s+00:04/)
    expect(app.get(testID('inspector')).text()).toContain('00:04')

    await click(app, testID('revoke-open'))
    expect(app.find(testID('revoke-dialog')).exists()).toBe(true)
    snapshot = {
      kpis: { ...emptyKPIs, active_units: 1, in_flight_instances: 1, expired_timeouts: 1 },
      in_flight: [radar('live-row', 2, { can_operate: false, timeout_state: { phase: 'EXPIRED' },
        gate_slots: { filled: 1, total: 3, missing_slots: ['live-slot'] } })],
    }
    socket.receive(1)
    await vi.advanceTimersByTimeAsync(300)
    await flushPromises()
    const inspector = app.get(testID('inspector'))
    expect(inspector.text()).toContain('EXPIRED')
    expect(inspector.text()).toContain('live-slot')
    expect(inspector.text()).toMatch(/1\s*\/\s*3/)
    expect(app.find(testID('revoke-open')).exists()).toBe(false)
    expect(app.find(testID('revoke-dialog')).exists()).toBe(false)
    expect(wire.writes()).toEqual([])

    snapshot = { kpis: emptyKPIs, in_flight: [] }
    socket.receive(2)
    await vi.advanceTimersByTimeAsync(300)
    await flushPromises()
    expect(app.find(testID('radar-row')).exists()).toBe(false)
    expect(app.find(testID('inspector-empty')).exists()).toBe(true)
  })

  it('REVOKE-CONFIRMATION: cancel by button and Escape, reject two emoji, reset draft and enable four characters', async () => {
    const wire = mockBrowser()
    const app = await open()
    await row(app, unitID, resourceKey).trigger('click')
    await click(app, testID('revoke-open'))
    const dialog = () => app.get(testID('revoke-dialog'))
    const confirm = () => dialog().get<HTMLInputElement>('input[name="confirm_unit_id"]')
    const reason = () => dialog().get<HTMLTextAreaElement>('textarea[name="reason"]')
    const submit = () => dialog().get<HTMLButtonElement>('button[type="submit"]')
    await confirm().setValue(unitID)
    await reason().setValue('🔒🔒')
    expect(submit().element.disabled).toBe(true)
    await dialog().get('form').trigger('submit')
    await flushPromises()
    expect(wire.writes()).toEqual([])

    await click(app, testID('revoke-cancel'))
    expect(app.find(testID('revoke-dialog')).exists()).toBe(false)
    expect(wire.writes()).toEqual([])
    expect(document.activeElement).toBe(app.get(testID('revoke-open')).element)

    await click(app, testID('revoke-open'))
    expect(confirm().element.value).toBe('')
    expect(reason().element.value).toBe('')
    await confirm().setValue(unitID)
    await reason().setValue('ab')
    expect(submit().element.disabled).toBe(true)
    await reason().setValue('abcd')
    expect(submit().element.disabled).toBe(false)
    await dialog().trigger('keydown', { key: 'Escape' })
    await flushPromises()
    expect(app.find(testID('revoke-dialog')).exists()).toBe(false)
    expect(wire.writes()).toEqual([])
    expect(document.activeElement).toBe(app.get(testID('revoke-open')).element)
    await row(app, 'await-checks', resourceKey).trigger('click')
    expect(app.get(testID('inspector')).text()).toContain('independent-review')
  })

  it('DIRECTORY-TREE: virtual all-directories scope restores root and readable trees nest without unreadable parents', async () => {
    const treeDirs = [
      directory('/ops', true, true, 'public'),
      directory('/ops/ci', true, true, 'public'),
      directory('/ops/view-only', false, false, 'internal'),
      directory('/sec/isolated', true, true, 'private', true),
    ]
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) return json({ directories: treeDirs, archived_unit_count: 5 })
      if (r.url.pathname === routes.detail) {
        const path = r.url.searchParams.get('path')
        const found = treeDirs.find(entry => entry.path === path)
        if (!found) return notFound()
        return json({ ...found, can_read: true, effective_role: found.can_govern ? 'owner' : 'viewer',
          units: path === '/ops/ci' ? [activeUnit('tree-unit')] : [] })
      }
    })
    const app = await openWithTokens('/')
    const overviewTreeitem = (path: string) => {
      const node = app.get(dir(path)).element.closest('[role="treeitem"]')
      expect(node).not.toBeNull()
      return node!
    }
    expect(app.get(testID('all-directories')).attributes('data-directory-path')).toBe('/')
    expect(overviewTreeitem('/ops').getAttribute('aria-level')).toBe('2')
    expect(overviewTreeitem('/ops/ci').getAttribute('aria-level')).toBe('3')
    expect(overviewTreeitem('/sec/isolated').getAttribute('aria-level')).toBe('2')
    expect(app.find(dir('/sec')).exists()).toBe(false)
    expect(app.findAll(testID('tree-branch-toggle'))).toHaveLength(1)
    await click(app, dir('/ops/ci'))
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe('/ops/ci')
    await click(app, testID('all-directories'))
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe('/')
    await click(app, testID('tree-branch-toggle'))
    expect(app.find(dir('/ops/ci')).exists()).toBe(false)
    await click(app, testID('tree-branch-toggle'))
    expect(app.find(dir('/ops/ci')).exists()).toBe(true)

    await router.push('/directories')
    await flushPromises()
    expect(overviewTreeitem('/ops').getAttribute('aria-level')).toBe('1')
    expect(overviewTreeitem('/ops/ci').getAttribute('aria-level')).toBe('2')
    expect(app.get(dir('/ops/ci')).attributes('data-visibility')).toBe('public')
    expect(app.get(dir('/ops/view-only')).attributes('data-visibility')).toBe('internal')
    expect(app.get(dir('/sec/isolated')).attributes('data-visibility')).toBe('private')
    expect(app.get(dir('/ops')).classes()).toContain('vis-public')
    expect(app.get(dir('/ops/view-only')).classes()).toContain('vis-internal')
    expect(app.get(dir('/sec/isolated')).classes()).toContain('vis-private')
    expect(app.find(dir('/sec')).exists()).toBe(false)
    const tree = app.get('.directory-tree')
    const list = app.get('.directory-tree-list')
    const archive = app.get(testID('archive-library'))
    expect(list.element.nextElementSibling).toBe(archive.element)
    expect(tree.element.contains(archive.element)).toBe(true)
    expect(getComputedStyle(list.element).overflow).toBe('auto')
    expect(getComputedStyle(archive.element).flexShrink).toBe('0')

    await click(app, dir('/ops/ci'))
    await click(app, unitRow('tree-unit'))
    await drag(app, 'tree-unit', dir('/ops/view-only'))
    expect(wire.calls(routes.move, 'POST')).toHaveLength(0)
    await drag(app, 'tree-unit', dir('/ops'))
    expect(wire.calls(routes.move, 'POST').map(r => (r.body as { target_dir: string }).target_dir)).toEqual(['/ops'])
  })

  it('DIR-OBSOLETE-404: a stale detail 404 cannot override a newer sibling selection', async () => {
    const staleDetail = deferred<Response>()
    const sibling = { ...activeUnit('sibling-unit'), dir_path: target }
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) return json({ directories: [directory(source), directory(target)], archived_unit_count: 0 })
      if (r.url.pathname === routes.detail) {
        const path = r.url.searchParams.get('path')
        if (path === source) return staleDetail.promise
        if (path === target) return json({ ...directory(target), can_read: true, effective_role: 'owner', units: [sibling] })
        return notFound()
      }
    })
    const app = await open('/directories')
    await click(app, dir(target))
    expect(unitIDs(app)).toEqual(['sibling-unit'])
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    const listReads = wire.calls(routes.dirs).length
    staleDetail.resolve(notFound())
    await flushPromises()
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    expect(unitIDs(app)).toEqual(['sibling-unit'])
    expect(wire.calls(routes.dirs)).toHaveLength(listReads)
  })

  it('DIR-OBSOLETE-404: a recovery list cannot replace a selection made while it is in flight', async () => {
    const recoveryList = deferred<Response>()
    let listCalls = 0
    mockBrowser(r => {
      if (r.url.pathname === routes.dirs) {
        listCalls += 1
        return listCalls <= 2
          ? json({ directories: [directory(vault), directory(target)], archived_unit_count: 0 })
          : recoveryList.promise
      }
      if (r.url.pathname === routes.detail) {
        const path = r.url.searchParams.get('path')
        if (path === vault) return notFound()
        if (path === target) return json({ ...directory(target), can_read: true, effective_role: 'owner',
          units: [{ ...activeUnit('sibling-after-recovery'), dir_path: target }] })
        return notFound()
      }
    })
    const app = await open('/directories')
    expect(listCalls).toBeGreaterThanOrEqual(3)
    await click(app, dir(target))
    expect(unitIDs(app)).toEqual(['sibling-after-recovery'])
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    recoveryList.resolve(json({ directories: [directory(source)], archived_unit_count: 9 }))
    await flushPromises()
    expect(app.get(dir(target)).attributes('aria-current')).toBe('true')
    expect(unitIDs(app)).toEqual(['sibling-after-recovery'])
    expect(app.find(dir(source)).exists()).toBe(false)
    expect(app.find(dir(target)).exists()).toBe(true)
  })

  it('DIR-UNBOUND-SETTINGS: settings draft stays bound to the loaded directory detail', async () => {
    const detailB = deferred<Response>()
    let bLoaded = false
    const bSettings = { visibility: 'private', vault_fence: true }
    const wire = mockBrowser(r => {
      const path = r.url.searchParams.get('path')
      if (r.url.pathname === routes.dirs) return json({
        directories: [directory('/a', true, true, 'public', false),
          directory('/b', true, true, bSettings.visibility, bSettings.vault_fence)], archived_unit_count: 0,
      })
      if (r.url.pathname === routes.detail) {
        if (path === '/a') return json({ ...directory('/a', true, true, 'public', false), can_read: true, effective_role: 'owner', units: [] })
        if (path === '/b') return bLoaded
          ? json({ ...directory('/b', true, true, bSettings.visibility, bSettings.vault_fence), can_read: true, effective_role: 'owner', units: [] })
          : detailB.promise
        return notFound()
      }
      if (r.url.pathname === routes.settings && r.method === 'PATCH') {
        const body = r.body as { visibility: string; vault_fence: boolean }
        bSettings.visibility = body.visibility
        bSettings.vault_fence = body.vault_fence
        return json({ path, ...body })
      }
    })
    const app = await open('/directories')
    await click(app, tab('settings'))
    expect(app.get('[role="tabpanel"]').get<HTMLSelectElement>('select[name="visibility"]').element.value).toBe('public')
    await click(app, dir('/b'))
    await click(app, tab('settings'))
    const pending = app.get('[role="tabpanel"]')
    expect(pending.findAll<HTMLInputElement | HTMLSelectElement>('input, select').every(el => el.element.disabled)).toBe(true)
    expect(pending.element.querySelector('button[type="submit"]:enabled')).toBeNull()
    await pending.get('form').trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.settings, 'PATCH')).toHaveLength(0)

    bLoaded = true
    detailB.resolve(json({ ...directory('/b', true, true, 'private', true), can_read: true, effective_role: 'owner', units: [] }))
    await flushPromises()
    const loaded = app.get('[role="tabpanel"]')
    expect(loaded.get<HTMLSelectElement>('select[name="visibility"]').element.value).toBe('private')
    expect(loaded.get<HTMLInputElement>('input[name="vault_fence"]').element.checked).toBe(true)
    expect(loaded.get('button[type="submit"]').element.matches(':disabled')).toBe(false)

    await loaded.get('select[name="visibility"]').setValue('internal')
    await loaded.get('input[name="vault_fence"]').setValue(false)
    await loaded.get('form').trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.settings, 'PATCH').map(r => [r.url.searchParams.get('path'), r.body])).toEqual([
      ['/b', { visibility: 'internal', vault_fence: false }],
    ])
  })

  it('DIR-MUTATION-AUTHZ: a settings write that revokes governance drops cached grants and disables writes', async () => {
    let govern = true
    let fenced = false
    let grantsReads = 0
    const wire = mockBrowser(r => {
      const path = r.url.searchParams.get('path')
      if (r.url.pathname === routes.dirs) return json({
        directories: [directory(source, govern, govern, 'public', fenced)], archived_unit_count: 0,
      })
      if (r.url.pathname === routes.detail && path === source) return json({
        ...directory(source, govern, govern, 'public', fenced), can_read: true,
        effective_role: govern ? 'owner' : 'viewer', units,
      })
      if (r.url.pathname === routes.grants && r.method === 'GET') {
        grantsReads += 1
        if (!govern) return forbidden()
        return json({ path: source, vault_fence: fenced, fenced_at: '/ops', direct: [],
          inherited: [{ principal_type: 'user', principal_id: 'ops-parent-owner', role: 'owner', source_dir: '/ops', dir_path: '/ops' }] })
      }
      if (r.url.pathname === routes.settings && r.method === 'PATCH') {
        const body = r.body as { visibility: string; vault_fence: boolean }
        fenced = body.vault_fence
        govern = false
        return json({ path, ...body })
      }
    })
    const app = await open('/directories')
    await click(app, tab('humans'))
    expect(app.get('[role="tabpanel"]').find(grantRow('user', 'ops-parent-owner', 'inherited')).exists()).toBe(true)
    expect(grantsReads).toBe(1)
    await click(app, tab('settings'))
    await app.get('[role="tabpanel"]').get('input[name="vault_fence"]').setValue(true)
    await app.get('[role="tabpanel"]').get('form').trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.settings, 'PATCH')).toHaveLength(1)
    expect(grantsReads).toBe(1)
    await click(app, tab('humans'))
    const humans = app.get('[role="tabpanel"]')
    expect(humans.text()).toContain('需要目录 Owner 治理权限')
    expect(humans.element.querySelector(testID('grant-row'))).toBeNull()
    expect(humans.text()).not.toContain('ops-parent-owner')
    expectNonEditable(humans)
    for (const form of humans.findAll('form')) await form.trigger('submit')
    await flushPromises()
    await click(app, tab('settings'))
    const settings = app.get('[role="tabpanel"]')
    expect(settings.findAll<HTMLInputElement | HTMLSelectElement>('input, select').every(el => el.element.disabled)).toBe(true)
    expect(settings.element.querySelector('[type="submit"]:enabled')).toBeNull()
    expect(wire.writes()).toHaveLength(1)
    expect(wire.calls(routes.grants)).toHaveLength(1)
  })

  it('DIR-MUTATION-AUTHZ: settings save keeps authoritative effective visibility under a private parent', async () => {
    const privateChild = (vaultFence: boolean) => ({
      ...directory('/ops/ci', true, true, 'public', vaultFence), effective_visibility: 'private' as const,
    })
    let fenced = false
    const wire = mockBrowser(r => {
      const path = r.url.searchParams.get('path')
      if (r.url.pathname === routes.dirs) return json({
        directories: [directory('/ops', false, false, 'private'), privateChild(fenced)], archived_unit_count: 0,
      })
      if (r.url.pathname === routes.detail && path === '/ops/ci') return json({
        ...privateChild(fenced), can_read: true, effective_role: 'owner', units: [],
      })
      if (r.url.pathname === routes.settings && r.method === 'PATCH') {
        const body = r.body as { visibility: string; vault_fence: boolean }
        fenced = body.vault_fence
        return json({ path, visibility: body.visibility, vault_fence: body.vault_fence })
      }
    })
    const app = await openWithTokens('/directories')
    await click(app, dir('/ops/ci'))
    await click(app, tab('settings'))
    await app.get('[role="tabpanel"]').get('input[name="vault_fence"]').setValue(true)
    await app.get('[role="tabpanel"]').get('form').trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.settings, 'PATCH').map(r => r.body)).toEqual([
      { visibility: 'public', vault_fence: true },
    ])
    const child = app.get(dir('/ops/ci'))
    expect(child.attributes('data-visibility')).toBe('private')
    expect(child.classes()).toContain('vis-private')
    expect(child.text()).toContain('私有')
    expect(child.element.querySelector(testID('directory-lock'))).not.toBeNull()
  })

  it('DIR-STALE-DRAG: canceled and archive drops cannot replay old units while a valid multi-select drag moves current IDs', async () => {
    const wire = mockBrowser(r => {
      if (r.method === 'POST' && r.url.pathname === routes.move) {
        const body = r.body as { unit_id: string; target_dir: string }
        return json({ unit_id: body.unit_id, dir_path: body.target_dir, moved: true })
      }
    })
    const app = await open('/directories')
    await click(app, dir(source))
    await click(app, unitRow('first'))
    const stale = new DataTransfer()
    await app.get(unitRow('first')).trigger('dragstart', { dataTransfer: stale })
    await app.get(unitRow('first')).trigger('dragend', { dataTransfer: stale })
    const unrelated = new DataTransfer()
    unrelated.setData('text/plain', 'selected browser text')
    await app.get(dir(target)).trigger('dragover', { dataTransfer: unrelated })
    await app.get(dir(target)).trigger('drop', { dataTransfer: unrelated })
    await flushPromises()
    expect(wire.calls(routes.move, 'POST')).toHaveLength(0)

    const archivedDrag = new DataTransfer()
    await app.get(unitRow('first')).trigger('dragstart', { dataTransfer: archivedDrag })
    await app.get(testID('archive-library')).trigger('dragover', { dataTransfer: archivedDrag })
    await app.get(testID('archive-library')).trigger('drop', { dataTransfer: archivedDrag })
    await flushPromises()
    expect(wire.calls(routes.move, 'POST')).toHaveLength(0)
    await app.get(unitRow('first')).trigger('dragend', { dataTransfer: archivedDrag })
    await app.get(dir(target)).trigger('drop', { dataTransfer: unrelated })
    await flushPromises()
    expect(wire.calls(routes.move, 'POST')).toHaveLength(0)

    await click(app, unitRow('second'), { ctrlKey: true })
    await drag(app, 'first', dir(target))
    const moves = wire.calls(routes.move, 'POST')
    expect(moves.map(r => (r.body as { unit_id: string }).unit_id)).toEqual(['first', 'second'])
    expect(moves.every(r => (r.body as { target_dir: string }).target_dir === target)).toBe(true)
  })

  it('DIR-MOVE-PROJECTION: moved, unchanged and conflicted results stay distinct and directory summaries refresh', async () => {
    const records = ['project-1', 'project-2', 'project-3'].map(id => ({ ...activeUnit(id), dir_path: source }))
    const counts = () => ({
      source: records.filter(record => record.dir_path === source).length,
      target: records.filter(record => record.dir_path === target).length,
    })
    const wire = mockBrowser(r => {
      if (r.url.pathname === routes.dirs) {
        const { source: sourceCount, target: targetCount } = counts()
        return json({ directories: [
          { ...directory(source), active_unit_count: sourceCount },
          { ...directory(target), active_unit_count: targetCount },
        ], archived_unit_count: 0 })
      }
      if (r.url.pathname === routes.detail) {
        const path = r.url.searchParams.get('path')
        if (path !== source && path !== target) return notFound()
        return json({ ...directory(path), can_read: true, effective_role: 'owner',
          units: records.filter(record => record.dir_path === path) })
      }
      if (r.method === 'POST' && r.url.pathname === routes.move) {
        const body = r.body as { unit_id: string; target_dir: string }
        const record = records.find(entry => entry.unit_id === body.unit_id)
        if (!record || body.target_dir !== target) return notFound()
        if (record.unit_id === 'project-3') {
          return json({ error: { code: 'conflict', message: 'target revision conflict' } }, 409)
        }
        record.dir_path = target
        return json({ unit_id: record.unit_id, dir_path: target, moved: record.unit_id === 'project-1' })
      }
    })
    const app = await open('/directories')
    await click(app, unitRow('project-1'))
    await click(app, unitRow('project-2'), { ctrlKey: true })
    await click(app, unitRow('project-3'), { ctrlKey: true })
    await drag(app, 'project-1', dir(target))
    expect(wire.calls(routes.move, 'POST')).toHaveLength(3)
    expect(app.get('[role="status"]').text()).toMatch(/成功\s*1[\s\S]*未变更\s*1[\s\S]*失败\s*1/)
    expect(app.get(dir(source)).attributes('aria-current')).toBe('true')
    expect(app.get(dir(source)).text()).toMatch(/×\s*1/)
    expect(app.get(dir(target)).text()).toMatch(/×\s*2/)
    expect(unitIDs(app)).toEqual(['project-3'])
  })

  it('PULSE-RECONNECT-SNAPSHOT: authenticated reconnect resyncs fresh Overview data without a pulse', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
    let currentItems = [...radarItems]
    let currentKPIs = { ...kpis }
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.overview) return
      const scope = r.url.searchParams.get('dir') ?? '/'
      const scoped = currentItems.filter(item => scope === '/' || item.dir_path === scope || item.dir_path.startsWith(`${scope}/`))
      return json({ kpis: currentKPIs, in_flight: scoped })
    })
    const app = await open()
    const initial = BrowserSocket.connections[0]!
    initial.open()
    await row(app, 'armed-sla').trigger('click')
    expect(app.get(testID('inspector')).text()).toContain('ARMED')
    initial.networkClose()
    currentItems = currentItems.filter(item => item.unit_id !== 'armed-sla')
    currentKPIs = { ...kpis, in_flight_instances: 10 }
    await vi.advanceTimersByTimeAsync(1000)
    expect(BrowserSocket.connections).toHaveLength(2)
    const replacement = BrowserSocket.connections[1]!
    const beforeReopen = wire.calls(routes.overview).length
    replacement.open()
    await flushPromises()
    expect(wire.calls(routes.overview).length).toBeGreaterThan(beforeReopen)
    expect(wire.calls(routes.overview).at(-1)?.url.searchParams.get('dir')).toBe('/')
    expect(app.findAll(`${testID('radar-row')}${unit('armed-sla')}`)).toHaveLength(0)
    expect(app.get(testID('inspector')).text()).not.toContain('armed-sla')
    expect(app.find(testID('inspector-empty')).exists()).toBe(true)
    expect(app.get('[data-kpi="in_flight_instances"]').text()).toContain('10')
  })

  it('HUD-INSPECTOR-SLOT: 30 radar rows stay viewport-bound with a 360px inspector and visible pulse drawer', async () => {
    const manyRows = Array.from({ length: 30 }, (_, index) =>
      radar(`bulk-${index + 1}`, 30 - index, { gate_slots: { filled: 1, total: 2 } }))
    mockBrowser(r => {
      if (r.url.pathname !== routes.overview) return
      const scope = r.url.searchParams.get('dir') ?? '/'
      return json({ kpis: { ...kpis, in_flight_instances: 30 }, in_flight: scope === '/' ? manyRows : [] })
    })
    const app = await openWithTokens('/')
    expect(app.findAll(testID('radar-row'))).toHaveLength(30)
    const shell = app.get('.hud-shell')
    const header = app.get('.hud-header')
    const workspace = app.get('.hud-workspace')
    const content = app.get('.hud-content')
    const layout = app.get('.overview-layout')
    const main = app.get('.overview-main')
    const inspector = app.get(testID('inspector'))
    const drawer = app.get(testID('pulse-drawer'))
    const shellCSS = getComputedStyle(shell.element)
    expect(shellCSS.display).toBe('flex')
    expect(shellCSS.flexDirection).toBe('column')
    expect(shellCSS.overflow).toBe('hidden')
    expect(shellCSS.height === '100vh' || shellCSS.height === `${window.innerHeight}px`).toBe(true)
    expect(getComputedStyle(header.element).height).toBe('44px')
    const workspaceCSS = getComputedStyle(workspace.element)
    expect(workspaceCSS.display).toBe('flex')
    expect(workspaceCSS.overflow).toBe('hidden')
    expect(parseFloat(workspaceCSS.minHeight) || 0).toBe(0)
    const contentCSS = getComputedStyle(content.element)
    expect(contentCSS.display).toBe('flex')
    expect(contentCSS.overflow).toBe('hidden')
    expect(parseFloat(contentCSS.minHeight) || 0).toBe(0)
    expect(parseFloat(getComputedStyle(layout.element).minHeight) || 0).toBe(0)
    expect(getComputedStyle(layout.element).overflow).toBe('hidden')
    expect(parseFloat(getComputedStyle(main.element).minHeight) || 0).toBe(0)
    expect(getComputedStyle(main.element).overflow).toBe('auto')
    const inspectorCSS = getComputedStyle(inspector.element)
    expect(inspectorCSS.width).toBe('360px')
    expect(inspectorCSS.position).toBe('static')
    expect(inspectorCSS.overflow).toBe('auto')
    expect(inspector.element.parentElement).toBe(workspace.element)
    expect(inspector.element.previousElementSibling).toBe(content.element)
    const drawerCSS = getComputedStyle(drawer.element)
    expect(drawerCSS.height).toBe('34px')
    expect(drawerCSS.flexShrink).toBe('0')
    expect(drawer.element.parentElement).toBe(shell.element)
    expect(workspace.element.nextElementSibling).toBe(drawer.element)

    const last = app.findAll(testID('radar-row')).at(-1)!
    await last.trigger('click')
    const selectedUnit = last.attributes('data-unit-id')!
    expect(selectedUnit).toBe('bulk-30')
    expect(app.get(testID('inspector')).text()).toContain('bulk-30')
    expect(app.get(testID('inspector')).text()).toContain('run/bulk-30')
    expect(app.get(testID('pulse-toggle')).isVisible()).toBe(true)
    await click(app, testID('pulse-toggle'))
    expect(getComputedStyle(drawer.element).height).toBe('176px')
    expect(app.get(testID('pulse-toggle')).isVisible()).toBe(true)
  })

  it('RADAR-DISPATCHED: a dispatched reflex is in flight with ice styling and not labeled IDLE', async () => {
    mockBrowser(r => {
      if (r.url.pathname !== routes.overview) return
      return json({ kpis: { ...kpis, in_flight_instances: 2 }, in_flight: [
        radar('dispatched-row', 2, { reflex_state: { phase: 'DISPATCHED' } }),
        radar('armed-row', 2, { timeout_state: { phase: 'ARMED', remaining_ms: 5000 } }),
      ] })
    })
    const app = await openWithTokens('/')
    const dispatchedRow = row(app, 'dispatched-row')
    const dispatchedBadge = dispatchedRow.get(testID('radar-status'))
    expect(dispatchedBadge.text()).toContain('DISPATCHED')
    expect(dispatchedBadge.text()).not.toContain('IDLE')
    expect(dispatchedRow.find('svg').attributes('data-glyph-kind')).toBe('reflex')
    const accent = getComputedStyle(dispatchedBadge.element)
    expect([accent.color, accent.borderLeftColor, accent.backgroundColor].some(color =>
      /^(?:rgb\(141, 180, 214\)|rgb\(77, 115, 150\)|#8db4d6|#4d7396)$/i.test(color))).toBe(true)
    const armedRow = row(app, 'armed-row')
    const armedBadge = armedRow.get(testID('radar-status'))
    expect(armedBadge.text()).toContain('ARMED')
    expect(armedBadge.text()).not.toContain('IDLE')
    expect(armedRow.find('svg').attributes('data-glyph-kind')).toBe('timeout')
  })

  it('GLYPH-SHAPE-CONTRACT: faceted dish, inward neuron arrowheads, ice ARMED and gray dashed nib lock', async () => {
    const signal = mount(PrimitiveGlyph, { props: { kind: 'signal' } })
    const signalSvg = signal.get<SVGElement>('svg')
    const dish = signalSvg.element.querySelector('[data-glyph-part="dish"]')
    expect(dish?.localName).toBe('polygon')
    const dishPoints = dish!.getAttribute('points')!.match(numberToken) ?? []
    expect(dishPoints.length / 2).toBeGreaterThanOrEqual(5)
    expect(signalSvg.findAll('[data-glyph-part="facet"]').length).toBeGreaterThanOrEqual(2)
    expect(signalSvg.findAll('[data-glyph-part="feed"]').length).toBeGreaterThanOrEqual(2)
    const arcs = Array.from(signalSvg.element.querySelectorAll('path')).flatMap(path =>
      path.getAttribute('d')?.match(/[Aa]/g) ?? [])
    expect(arcs).toHaveLength(2)

    const neuron = mount(PrimitiveGlyph, { props: { kind: 'neuron' } })
    const arrows = Array.from(neuron.get<SVGElement>('svg').element.querySelectorAll('[data-arrowhead]'))
    expect(arrows).toHaveLength(4)
    for (const arrow of arrows) {
      const nums = (arrow.getAttribute('points')!.match(numberToken) ?? []).map(Number)
      const points = [0, 2, 4].map(index => [nums[index]!, nums[index + 1]!] as Point)
      const distance = ([x, y]: Point) => Math.hypot(x - 26, y - 20)
      const tip = points.reduce((closest, candidate) => distance(candidate) < distance(closest) ? candidate : closest)
      const base = points.filter(point => point !== tip)
      const baseMid: Point = [(base[0]![0] + base[1]![0]) / 2, (base[0]![1] + base[1]![1]) / 2]
      const inward = (tip[0] - baseMid[0]) * (26 - baseMid[0]) + (tip[1] - baseMid[1]) * (20 - baseMid[1])
      expect(inward).toBeGreaterThan(0)
    }

    const armed = mount(PrimitiveGlyph, { props: { kind: 'timeout', state: 'ARMED' } })
    const armedStrokes = Array.from(armed.get<SVGElement>('svg').element.querySelectorAll('[stroke]'))
      .map(el => el.getAttribute('stroke')!.toLowerCase())
    expect(armedStrokes.length).toBeGreaterThan(0)
    expect(armedStrokes.every(stroke => stroke === '#8db4d6')).toBe(true)

    const task = mount(PrimitiveGlyph, { props: { kind: 'task', nibMissing: true } })
    const taskSvg = task.get<SVGElement>('svg')
    const lock = taskSvg.element.querySelector('[data-glyph-part="lock"]')
    expect(lock).not.toBeNull()
    expect(lock!.getAttribute('stroke')?.toLowerCase()).toBe('#5c697a')
    expect(lock!.getAttribute('stroke-dasharray')).toBeTruthy()
    expect(lock!.getAttribute('fill')).toBe('none')
    expect(task.text()).toContain('[⊘ 需 nib]')
    await task.setProps({ nibMissing: false })
    expect(taskSvg.element.querySelector('[data-glyph-part="lock"]')).toBeNull()
    expect(task.text()).not.toContain('[⊘ 需 nib]')
  })

  it('RADAR-PRIMITIVE-CUES: gate, ARMED timeout and cooldown reflex render their driving primitive glyphs', async () => {
    mockBrowser(r => {
      if (r.url.pathname !== routes.overview) return
      return json({ kpis: { ...kpis, in_flight_instances: 3, active_cooldowns: 1 }, in_flight: [
        radar('gate-3-4', 4, { gate_slots: { filled: 3, total: 4, missing_slots: ['final-slot'] } }),
        radar('armed-timeout', 3, { timeout_state: { phase: 'ARMED', remaining_ms: 5000 } }),
        radar('cooling-reflex', 2, { reflex_state: { phase: 'SUCCEEDED', cooldown_remaining_ms: 252_000, suppressed_cooldown_count: 2 } }),
      ] })
    })
    const app = await openWithTokens('/')
    expect(radarKeys(app)).toEqual([
      ['gate-3-4', 'run/gate-3-4'], ['armed-timeout', 'run/armed-timeout'], ['cooling-reflex', 'run/cooling-reflex'],
    ])
    const gateSvg = row(app, 'gate-3-4').get<SVGElement>('svg')
    expect(gateSvg.attributes('data-glyph-kind')).toBe('gate')
    expect(closedOutlines(gateSvg.element).some(points => matchesOutline(points,
      [[6, 6], [34, 6], [46, 20], [34, 34], [6, 34]]))).toBe(true)
    expect(row(app, 'gate-3-4').get(testID('radar-status')).text()).toContain('GATE 3/4')

    const armedSvg = row(app, 'armed-timeout').get<SVGElement>('svg')
    expect(armedSvg.attributes('data-glyph-kind')).toBe('timeout')
    expect(closedOutlines(armedSvg.element)).toHaveLength(2)
    expect(row(app, 'armed-timeout').get(testID('radar-status')).text()).toContain('ARMED')

    const cooldownRow = row(app, 'cooling-reflex')
    const cooldownSvg = cooldownRow.get<SVGElement>('svg')
    expect(cooldownSvg.attributes('data-glyph-kind')).toBe('reflex')
    expect(cooldownSvg.element.querySelector('rect[stroke="#DFB564"][stroke-dasharray]')).not.toBeNull()
    expect(cooldownSvg.text()).toMatch(/CD\s+04:12/)
    expect(cooldownRow.classes()).toContain('cooldown-row')
    const rowStyle = getComputedStyle(cooldownRow.element)
    expect(rowStyle.borderTopStyle).toBe('dashed')
    expect(rowStyle.borderTopColor).toMatch(/^(?:rgb\(223, 181, 100\)|#dfb564)$/i)
    expect(cooldownRow.get(testID('radar-status')).text()).toMatch(/COOLDOWN|CD/)
  })

  it('VIEWPOINT-UNAVAILABLE: a non-dev Bearer session hides act-as and local Owner and keeps Bearer replacement working', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.who) return
      const authorization = r.headers.get('Authorization')
      if (authorization === 'Bearer bearer-a') return json(whoami(false, false, 'user', 'bearer-a-id'))
      if (authorization === 'Bearer bearer-b') return json(whoami(false, false, 'user', 'bearer-b-id'))
      return unauthorized()
    })
    window.localStorage.setItem('nerv.bearerToken', 'bearer-a')
    const app = await open()
    expect(authState.mode).toBe('bearer')
    expect(authState.whoami?.dev_mode).toBe(false)
    expect(BrowserSocket.connections).toHaveLength(1)
    const initialSocket = BrowserSocket.connections[0]!
    expect(initialSocket.url.searchParams.get('token')).toBe('bearer-a')

    await click(app, testID('viewpoint-toggle'))
    expect(app.find(testID('viewpoint-form')).exists()).toBe(false)
    expect(app.find(testID('dev-owner-reset')).exists()).toBe(false)
    expect(app.find(testID('bearer-form')).exists()).toBe(true)

    const epoch = sessionState.epoch
    const requestCount = wire.requests.length
    await switchViewpoint('agent', 'bot-1')
    await switchToDevOwner()
    await flushPromises()
    expect(sessionState.epoch).toBe(epoch)
    expect(wire.requests).toHaveLength(requestCount)
    expect(BrowserSocket.connections).toEqual([initialSocket])
    expect(initialSocket.close).not.toHaveBeenCalled()
    expect(authState.mode).toBe('bearer')
    expect(authState.bearerToken).toBe('bearer-a')
    expect(window.localStorage.getItem('nerv.bearerToken')).toBe('bearer-a')

    await app.get('input[name="bearer_token"]').setValue('bearer-b')
    await app.get(testID('bearer-form')).trigger('submit')
    await flushPromises()
    expect(wire.calls(routes.who).at(-1)?.headers.get('Authorization')).toBe('Bearer bearer-b')
    expect(initialSocket.close).toHaveBeenCalledTimes(1)
    expect(BrowserSocket.connections).toHaveLength(2)
    const replacement = BrowserSocket.connections[1]!
    expect(replacement.url.searchParams.get('token')).toBe('bearer-b')
    expect(authState.bearerToken).toBe('bearer-b')
    expect(authState.whoami?.principal.id).toBe('bearer-b-id')
    expect(window.localStorage.getItem('nerv.bearerToken')).toBe('bearer-b')
    expect(wire.calls(routes.dirs).at(-1)?.headers.get('Authorization')).toBe('Bearer bearer-b')
    await click(app, testID('viewpoint-toggle'))
    expect(app.find(testID('viewpoint-form')).exists()).toBe(false)
    expect(app.find(testID('dev-owner-reset')).exists()).toBe(false)
  })

  it('VIEWPOINT-UNAVAILABLE: dev mode without allow_viewpoint_switch hides act-as and blocks switching', async () => {
    const wire = mockBrowser(r => {
      if (r.url.pathname !== routes.who) return
      return r.headers.get('Authorization') === 'Bearer bearer-c'
        ? json(whoami(true, false, 'agent', 'readonly-bot'))
        : unauthorized()
    })
    window.localStorage.setItem('nerv.bearerToken', 'bearer-c')
    const app = await open()
    expect(authState.whoami?.dev_mode).toBe(true)
    expect(authState.whoami?.allow_viewpoint_switch).toBe(false)
    await click(app, testID('viewpoint-toggle'))
    expect(app.find(testID('viewpoint-form')).exists()).toBe(false)
    expect(app.find(testID('dev-owner-reset')).exists()).toBe(true)
    const epoch = sessionState.epoch
    const requestCount = wire.requests.length
    const socket = BrowserSocket.connections[0]!
    await switchViewpoint('user', 'someone')
    await flushPromises()
    expect(sessionState.epoch).toBe(epoch)
    expect(wire.requests).toHaveLength(requestCount)
    expect(BrowserSocket.connections).toEqual([socket])
    expect(socket.close).not.toHaveBeenCalled()
    expect(authState.mode).toBe('bearer')
    expect(authState.bearerToken).toBe('bearer-c')
  })
})
