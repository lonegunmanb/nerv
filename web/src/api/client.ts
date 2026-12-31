import { reactive } from 'vue'

export interface WhoAmI {
  principal: { type: 'user' | 'agent'; id: string; is_local_dev_owner: boolean }
  dev_mode: boolean
  allow_viewpoint_switch: boolean
  db_driver: string
}

interface AuthState {
  mode: 'dev_owner' | 'act_as' | 'bearer'
  actAsType: 'user' | 'agent'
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

export function readStoredBearerToken(): string | null {
  return window.localStorage?.getItem?.('nerv.bearerToken') ?? null
}

export class NotFoundError extends Error {}

export async function apiFetch<T>(_path: string, _init?: RequestInit): Promise<T> {
  throw new Error('Slice 043 REST client is a scaffold')
}
