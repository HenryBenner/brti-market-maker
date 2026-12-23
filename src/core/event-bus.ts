export class EventBus<E extends object> {
  private listeners = new Map<keyof E, Set<(value: never) => void | Promise<void>>>();
  on<K extends keyof E>(event: K, fn: (value: E[K]) => void | Promise<void>): () => void {
    const handlers=this.listeners.get(event)??new Set();
    const wrapped=fn as (value: never)=>void|Promise<void>;
    handlers.add(wrapped); this.listeners.set(event,handlers);
    return ()=>{handlers.delete(wrapped);};
  }
  /** Start all handlers immediately; fast-path callers need not await strategy handlers. */
  async emit<K extends keyof E>(event: K,value: E[K]): Promise<void> {
    const results=await Promise.allSettled([...this.listeners.get(event)??[]].map(fn=>Promise.resolve().then(()=>fn(value as never))));
    const errors=results.filter(r=>r.status==="rejected");
    if(errors.length) throw new AggregateError(errors.map(e=>e.reason),"event handler failed");
  }
}

