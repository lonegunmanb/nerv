import { reactive } from 'vue'

export type Visibility = 'public' | 'internal' | 'private'
export type Role = 'owner' | 'operator' | 'viewer'
export type PrincipalType = 'user' | 'agent'

export interface Principal {
  type: PrincipalType
  id: string
  is_local_dev_owner: boolean
}

export interface WhoAmI {
  principal: Principal
  dev_mode: boolean
  allow_viewpoint_switch: boolean
  db_driver: string
}

interface AuthState {
  mode: 'dev_owner' | 'act_as' | 'bearer'
  actAsType: PrincipalType
  actAsID: string
  bearerToken: string
  whoami: WhoAmI | null
}

export const authState = reactive<AuthState>({
  mode: 'dev_owner',
  actAsType: 'user',
  actAsID: '',
  bearerToken: '',
  whoami: null,
})

export const sessionState = reactive({
  epoch: 0,
  ready: false,
  authRequired: false,
  resyncToken: 0,
})

export interface DirectorySummary {
  path: string
  visibility: Visibility
  effective_visibility: Visibility
  vault_fence: boolean
  can_operate: boolean
  can_govern: boolean
  active_unit_count: number
}

export interface UnitRecord {
  unit_id: string
  plan_revision: string
  source_path: string
  status: string
  retire_reason?: string
  authz_epoch: number
  created_at: string
  updated_at: string
  archived_at?: string | null
  dir_path: string
  visibility?: Visibility | ''
}

export interface DirectoryDetail extends DirectorySummary {
  can_read: boolean
  effective_role?: Role
  created_at?: string
  updated_at?: string
  units: UnitRecord[]
}

export interface DirectoryListResponse {
  directories: DirectorySummary[]
  archived_unit_count: number
}

export interface GateSlots {
  filled: number
  total: number
  missing_slots?: string[]
  tri_state?: string
}

export interface TimeoutState {
  phase?: string
  remaining_ms?: number
  next_fire_at?: string
}

export interface ReflexState {
  phase?: string
  mode?: string
  operation_id?: string
  remote_ref?: string
  attempt?: number
  cooldown_remaining_ms?: number
  suppressed_cooldown_count?: number
  last_succeeded_at?: string
  revoked?: boolean
  updated_at?: string
}

export interface RadarItem {
  unit_id: string
  dir_path: string
  resource_key: string
  urgency_rank: number
  can_operate?: boolean
  gate_slots: GateSlots
  timeout_state: TimeoutState
  reflex_state: ReflexState
}

export interface OverviewKPIs {
  active_units: number
  in_flight_instances: number
  pending_triage_actions: number
  active_cooldowns: number
  expired_timeouts: number
}

export interface OverviewResponse {
  kpis: OverviewKPIs
  in_flight: RadarItem[]
}

export interface GrantView {
  dir_path: string
  principal_type: PrincipalType
  principal_id: string
  role: Role
  source_dir?: string
  created_at?: string
}

export interface GrantsResponse {
  path: string
  vault_fence: boolean
  fenced_at?: string
  direct: GrantView[]
  inherited: GrantView[]
}

export interface MoveResponse {
  unit_id: string
  dir_path: string
  moved: boolean
}

export interface RevokeResponse {
  unit_id: string
  status: string
  reason: string
}

export interface PulseEvent {
  seq: number
  kind: string
  unit_id?: string
  dir_path: string
  resource_key?: string
  summary: string
  timestamp: string
}

export const hudData = reactive({
  directories: [] as DirectorySummary[],
  inFlight: [] as RadarItem[],
  archivedUnitCount: 0,
})

export const pulseState = reactive({
  events: [] as PulseEvent[],
})

export function readStoredBearerToken(): string | null {
  try {
    const storage = window.localStorage
    if (!storage || typeof storage.getItem !== 'function') return null
    return storage.getItem('nerv.bearerToken') ?? null
  } catch {
    return null
  }
}

export function clearStoredBearerToken(): void {
  try {
    const storage = window.localStorage
    if (storage && typeof storage.removeItem === 'function') {
      storage.removeItem('nerv.bearerToken')
    }
  } catch {
    // Storage is optional in hardened browser contexts.
  }
}

export class NotFoundError extends Error {
  readonly status = 404
  constructor(message = 'resource not found') {
    super(message)
    this.name = 'NotFoundError'
  }
}

export class ApiError extends Error {
  readonly status: number
  readonly code: string
  constructor(message: string, status: number, code = 'error') {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
  }
}

interface ErrorEnvelope {
  error?: { code?: string; message?: string }
}

async function parseError(response: Response): Promise<{ code: string; message: string }> {
  try {
    const payload = (await response.json()) as ErrorEnvelope
    return {
      code: payload.error?.code ?? 'error',
      message: payload.error?.message ?? response.statusText ?? 'request failed',
    }
  } catch {
    return { code: 'error', message: response.statusText || 'request failed' }
  }
}

function viewpointAllowed(): boolean {
  const who = authState.whoami
  return !who || (who.dev_mode && who.allow_viewpoint_switch)
}

export async function apiFetch<T>(path: string, init: RequestInit = {}): Promise<T> {
  const epoch = sessionState.epoch
  const headers = new Headers(init.headers)
  if (authState.mode === 'bearer' && authState.bearerToken) {
    headers.set('Authorization', `Bearer ${authState.bearerToken}`)
  } else if (authState.mode === 'act_as' && viewpointAllowed()) {
    headers.set('X-Nerv-Act-As-Type', authState.actAsType)
    headers.set('X-Nerv-Act-As-ID', authState.actAsID)
  }
  if (init.body !== undefined && init.body !== null && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json')
  }
  const response = await fetch(path, { ...init, headers })
  if (response.status === 401) {
    if (epoch === sessionState.epoch) {
      sessionState.authRequired = true
    }
    const info = await parseError(response)
    throw new ApiError(info.message, 401, info.code)
  }
  if (response.status === 404) {
    const info = await parseError(response)
    throw new NotFoundError(info.message || 'resource not found')
  }
  if (!response.ok) {
    const info = await parseError(response)
    throw new ApiError(info.message, response.status, info.code)
  }
  if (response.status === 204) return undefined as T
  return (await response.json()) as T
}

type PulseListener = (event: PulseEvent) => void
const pulseListeners = new Set<PulseListener>()

export function subscribePulse(listener: PulseListener): () => void {
  pulseListeners.add(listener)
  return () => {
    pulseListeners.delete(listener)
  }
}

let socket: WebSocket | null = null
let reconnectTimer: ReturnType<typeof setTimeout> | null = null
let reconnectDelay = 1000

function clearReconnectTimer() {
  if (reconnectTimer !== null) {
    clearTimeout(reconnectTimer)
    reconnectTimer = null
  }
}

function closeCurrentSocket() {
  const current = socket
  socket = null
  if (current && current.readyState !== 3) {
    current.close()
  }
}

function clearPulseRuntime() {
  clearReconnectTimer()
  closeCurrentSocket()
  reconnectDelay = 1000
  pulseState.events.splice(0)
}

function pulseURL(): string {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  const url = new URL(`${protocol}//${window.location.host}/api/v1/ws`)
  if (authState.mode === 'bearer' && authState.bearerToken) {
    url.searchParams.set('token', authState.bearerToken)
  } else if (authState.mode === 'act_as' && viewpointAllowed()) {
    url.searchParams.set('act_as_type', authState.actAsType)
    url.searchParams.set('act_as_id', authState.actAsID)
  }
  return url.toString()
}

function scheduleReconnect(epoch: number) {
  if (epoch !== sessionState.epoch || reconnectTimer !== null) return
  const delay = reconnectDelay
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null
    if (epoch !== sessionState.epoch) return
    reconnectDelay = Math.min(reconnectDelay * 2, 8000)
    openSocket(epoch, true)
  }, delay)
}

function openSocket(epoch: number, isReconnect = false) {
  if (epoch !== sessionState.epoch) return
  const ws = new WebSocket(pulseURL())
  socket = ws
  ws.onopen = () => {
    if (epoch !== sessionState.epoch || socket !== ws) return
    reconnectDelay = 1000
    if (isReconnect) {
      sessionState.resyncToken += 1
    }
  }
  ws.onmessage = (event: MessageEvent) => {
    if (epoch !== sessionState.epoch || socket !== ws) return
    try {
      const data = JSON.parse(String(event.data)) as PulseEvent
      if (pulseState.events.length > 0 && pulseState.events[pulseState.events.length - 1]?.seq === data.seq) {
        return
      }
      if (pulseState.events.length >= 100) {
        pulseState.events.splice(0, pulseState.events.length - 99)
      }
      pulseState.events.push(data)
      for (const listener of [...pulseListeners]) listener(data)
    } catch {
      // Ignore malformed frames; the stream remains live.
    }
  }
  ws.onclose = () => {
    if (epoch !== sessionState.epoch || socket !== ws) return
    socket = null
    scheduleReconnect(epoch)
  }
}

function connectPulse(epoch: number) {
  if (epoch !== sessionState.epoch) return
  closeCurrentSocket()
  reconnectDelay = 1000
  openSocket(epoch)
}

export function clearHudData() {
  hudData.directories.splice(0)
  hudData.inFlight.splice(0)
  hudData.archivedUnitCount = 0
}

function beginIdentityChange(): number {
  sessionState.epoch += 1
  sessionState.ready = false
  clearPulseRuntime()
  clearHudData()
  return sessionState.epoch
}

export async function bootstrapAuth(): Promise<void> {
  const epoch = sessionState.epoch
  try {
    const who = await apiFetch<WhoAmI>('/api/v1/whoami')
    if (epoch !== sessionState.epoch) return
    authState.whoami = who
    sessionState.ready = true
    sessionState.authRequired = false
    connectPulse(epoch)
  } catch (error) {
    if (epoch !== sessionState.epoch) return
    sessionState.ready = false
    authState.whoami = null
    if (error instanceof ApiError && error.status === 401) {
      sessionState.authRequired = true
    }
  }
}

export async function startSession(): Promise<void> {
  sessionState.epoch += 1
  sessionState.ready = false
  sessionState.authRequired = false
  clearPulseRuntime()
  clearHudData()
  const stored = readStoredBearerToken()
  if (stored && authState.mode === 'dev_owner') {
    authState.mode = 'bearer'
    authState.bearerToken = stored
  }
  await bootstrapAuth()
}

export async function switchViewpoint(type: PrincipalType, id: string): Promise<void> {
  if (!viewpointAllowed()) return
  beginIdentityChange()
  authState.mode = 'act_as'
  authState.actAsType = type
  authState.actAsID = id
  authState.bearerToken = ''
  await bootstrapAuth()
}

export async function switchToDevOwner(): Promise<void> {
  if (authState.whoami && !authState.whoami.dev_mode) return
  beginIdentityChange()
  authState.mode = 'dev_owner'
  authState.actAsType = 'user'
  authState.actAsID = ''
  authState.bearerToken = ''
  clearStoredBearerToken()
  await bootstrapAuth()
}

export async function switchBearerToken(token: string): Promise<void> {
  beginIdentityChange()
  authState.mode = 'bearer'
  authState.bearerToken = token
  authState.actAsType = 'user'
  authState.actAsID = ''
  authState.whoami = null
  try {
    window.localStorage?.setItem?.('nerv.bearerToken', token)
  } catch {
    // Storage is optional in hardened browser contexts.
  }
  await bootstrapAuth()
}

export function teardownPulse() {
  clearReconnectTimer()
  closeCurrentSocket()
  pulseListeners.clear()
}

export function directoryQuery(path: string): string {
  return new URLSearchParams({ path }).toString()
}

export function unitRevokePath(unitID: string): string {
  return `/api/v1/units/${encodeURIComponent(unitID)}/revoke`
}
