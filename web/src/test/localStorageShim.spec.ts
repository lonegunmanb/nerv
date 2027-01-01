import { describe, expect, it } from 'vitest'

describe('in-memory localStorage shim', () => {
  it('supports getItem, setItem, removeItem, and clear', () => {
    expect(localStorage.length).toBe(0)
    expect(window.localStorage).toBe(localStorage)

    localStorage.setItem('nerv.bearerToken', 'token-a')
    localStorage.setItem('other', 'value-b')
    expect(localStorage.getItem('nerv.bearerToken')).toBe('token-a')
    expect(window.localStorage.getItem('other')).toBe('value-b')
    expect(localStorage.getItem('missing')).toBeNull()
    expect(localStorage.length).toBe(2)
    expect(localStorage.key(0)).toBe('nerv.bearerToken')

    localStorage.removeItem('nerv.bearerToken')
    expect(localStorage.getItem('nerv.bearerToken')).toBeNull()
    expect(localStorage.getItem('other')).toBe('value-b')

    localStorage.clear()
    expect(localStorage.length).toBe(0)
    expect(localStorage.getItem('other')).toBeNull()
    expect(localStorage.key(0)).toBeNull()
  })

  it('sets a value that must not leak to the next test', () => {
    expect(localStorage.length).toBe(0)
    localStorage.setItem('leaked-for-next-test', 'should-not-persist')
  })

  it('starts each test with empty deterministic storage', () => {
    expect(localStorage.length).toBe(0)
    expect(localStorage.getItem('leaked-for-next-test')).toBeNull()
  })
})
