import type { KeyboardEvent } from "react";

/**
 * WAI-ARIA horizontal tablist keyboard navigation:
 * ArrowRight / ArrowLeft wrap across enabled tabs, Home / End jump to first / last,
 * moving focus and activating the target tab.
 */
export function handleTabListKeyDown(e: KeyboardEvent<HTMLElement>): void {
  const key = e.key;
  if (key !== "ArrowRight" && key !== "ArrowLeft" && key !== "Home" && key !== "End") {
    return;
  }

  const tablist = e.currentTarget;
  const enabledTabs = Array.from(
    tablist.querySelectorAll<HTMLButtonElement>('[role="tab"]:not(:disabled)'),
  );
  if (enabledTabs.length <= 1) return;

  const activeEl = document.activeElement as HTMLButtonElement | null;
  const currentIdx = activeEl ? enabledTabs.indexOf(activeEl) : -1;
  if (currentIdx === -1) return;

  let nextIdx: number;
  if (key === "ArrowRight") {
    nextIdx = (currentIdx + 1) % enabledTabs.length;
  } else if (key === "ArrowLeft") {
    nextIdx = (currentIdx - 1 + enabledTabs.length) % enabledTabs.length;
  } else if (key === "Home") {
    nextIdx = 0;
  } else {
    nextIdx = enabledTabs.length - 1;
  }

  e.preventDefault();
  const nextTab = enabledTabs[nextIdx];
  nextTab.focus();
  nextTab.click();
}
