/**
 * Progressive-enhancement Service Worker registration and user-confirmed
 * update prompt helper for the macOS Offline PWA and static web app.
 *
 * Updates download in the background while online, wait cleanly without
 * interrupting active analyses or lazy Worker/ExcelJS loads, and reload
 * only when the user clicks "Update & Reload".
 */

export interface SwRegistrationLike {
  readonly waiting: { postMessage(message: unknown): void } | null;
  readonly installing: SwWorkerLike | null;
  update?: () => Promise<unknown>;
  addEventListener(type: "updatefound", listener: () => void): void;
  removeEventListener?(type: "updatefound", listener: () => void): void;
}

export interface SwWorkerLike {
  readonly state: string;
  postMessage(message: unknown): void;
  addEventListener(type: "statechange", listener: () => void): void;
}

export interface SwContainerLike {
  readonly controller: unknown;
  register(scriptUrl: string): Promise<SwRegistrationLike>;
  addEventListener(type: "controllerchange", listener: () => void, options?: { once?: boolean }): void;
}

export function monitorServiceWorkerUpdates(
  container: SwContainerLike,
  scriptUrl: string,
  onUpdateReady: (applyUpdate: () => void) => void,
  onReload: () => void = () => window.location.reload(),
): () => void {
  let disposed = false;
  let reloading = false;
  let registration: SwRegistrationLike | null = null;
  let lastCheckMs = Date.now();

  const triggerApply = () => {
    const waiting = registration?.waiting;
    if (!waiting) {
      onReload();
      return;
    }
    container.addEventListener(
      "controllerchange",
      () => {
        if (reloading) return;
        reloading = true;
        onReload();
      },
      { once: true },
    );
    waiting.postMessage({ type: "SKIP_WAITING" });
  };

  const notifyIfWaiting = (reg: SwRegistrationLike) => {
    if (!disposed && reg.waiting && container.controller) {
      onUpdateReady(() => triggerApply());
    }
  };

  const handleUpdateFound = () => {
    if (!registration) return;
    const worker = registration.installing;
    if (!worker) return;
    worker.addEventListener("statechange", () => {
      if (!disposed && worker.state === "installed" && container.controller) {
        onUpdateReady(() => triggerApply());
      }
    });
  };

  void container
    .register(scriptUrl)
    .then((reg) => {
      if (disposed) return;
      registration = reg;
      notifyIfWaiting(reg);
      reg.addEventListener("updatefound", handleUpdateFound);
    })
    .catch(() => {
      // Offline cache registration is progressive enhancement
    });

  const handleVisibility = () => {
    if (
      document.visibilityState === "visible" &&
      registration?.update &&
      Date.now() - lastCheckMs > 5 * 60 * 1000
    ) {
      lastCheckMs = Date.now();
      void registration.update().catch(() => {});
    }
  };
  if (typeof document !== "undefined") {
    document.addEventListener("visibilitychange", handleVisibility);
  }

  return () => {
    disposed = true;
    registration?.removeEventListener?.("updatefound", handleUpdateFound);
    if (typeof document !== "undefined") {
      document.removeEventListener("visibilitychange", handleVisibility);
    }
  };
}
