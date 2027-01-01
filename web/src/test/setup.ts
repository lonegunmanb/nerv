import { beforeEach } from 'vitest'

class MemoryStorage implements Storage {
  private readonly entries = new Map<string, string>()

  get length(): number {
    return this.entries.size
  }

  clear(): void {
    this.entries.clear()
  }

  getItem(key: string): string | null {
    return this.entries.get(String(key)) ?? null
  }

  key(index: number): string | null {
    return Array.from(this.entries.keys())[index] ?? null
  }

  removeItem(key: string): void {
    this.entries.delete(String(key))
  }

  setItem(key: string, value: string): void {
    this.entries.set(String(key), String(value))
  }
}

const storage = new MemoryStorage()

function installLocalStorage(target: object): void {
  Object.defineProperty(target, 'localStorage', {
    configurable: true,
    enumerable: true,
    get: () => storage,
  })
}

installLocalStorage(globalThis)
if (typeof window !== 'undefined' && (window as unknown) !== (globalThis as unknown)) {
  installLocalStorage(window)
}

beforeEach(() => {
  storage.clear()
})
