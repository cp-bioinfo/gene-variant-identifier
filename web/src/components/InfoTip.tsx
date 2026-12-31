import {
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { createPortal } from "react-dom";
import { Info } from "lucide-react";

interface InfoTipProps {
  label: string;
  title?: string;
  children: ReactNode;
  align?: "left" | "center" | "right";
  variant?: "light" | "dark";
}

const VIEWPORT_MARGIN = 12;
const VERTICAL_GAP = 8;

export function InfoTip({
  label,
  title,
  children,
  align = "center",
  variant = "light",
}: InfoTipProps) {
  const [hovered, setHovered] = useState(false);
  const [pinned, setPinned] = useState(false);
  const [coords, setCoords] = useState<{ top: number; left: number } | null>(null);
  const wrapRef = useRef<HTMLSpanElement>(null);
  const buttonRef = useRef<HTMLButtonElement>(null);
  const popoverRef = useRef<HTMLSpanElement>(null);
  const leaveTimerRef = useRef<number | null>(null);
  const tipId = useId();
  const isOpen = hovered || pinned;

  const cancelLeaveTimer = useCallback(() => {
    if (leaveTimerRef.current !== null) {
      window.clearTimeout(leaveTimerRef.current);
      leaveTimerRef.current = null;
    }
  }, []);

  const scheduleHoverClose = useCallback(() => {
    cancelLeaveTimer();
    leaveTimerRef.current = window.setTimeout(() => {
      leaveTimerRef.current = null;
      setHovered(false);
    }, 90);
  }, [cancelLeaveTimer]);

  useEffect(() => () => cancelLeaveTimer(), [cancelLeaveTimer]);

  const updatePosition = useCallback(() => {
    const btn = buttonRef.current;
    const pop = popoverRef.current;
    if (!btn || !pop) return;

    const btnRect = btn.getBoundingClientRect();
    const popRect = pop.getBoundingClientRect();
    const vw = window.innerWidth;
    const vh = window.innerHeight;

    let preferredLeft: number;
    if (align === "left") {
      preferredLeft = btnRect.left;
    } else if (align === "right") {
      preferredLeft = btnRect.right - popRect.width;
    } else {
      preferredLeft = btnRect.left + btnRect.width / 2 - popRect.width / 2;
    }

    const maxLeft = Math.max(VIEWPORT_MARGIN, vw - popRect.width - VIEWPORT_MARGIN);
    const left = Math.min(Math.max(preferredLeft, VIEWPORT_MARGIN), maxLeft);

    const belowTop = btnRect.bottom + VERTICAL_GAP;
    const aboveTop = btnRect.top - popRect.height - VERTICAL_GAP;
    let top = belowTop;
    if (belowTop + popRect.height > vh - VIEWPORT_MARGIN && aboveTop >= VIEWPORT_MARGIN) {
      top = aboveTop;
    } else {
      const maxTop = Math.max(VIEWPORT_MARGIN, vh - popRect.height - VIEWPORT_MARGIN);
      top = Math.min(Math.max(belowTop, VIEWPORT_MARGIN), maxTop);
    }

    setCoords({ top, left });
  }, [align]);

  useLayoutEffect(() => {
    if (!isOpen) {
      setCoords(null);
      return;
    }
    updatePosition();
    window.addEventListener("resize", updatePosition);
    window.addEventListener("scroll", updatePosition, true);
    return () => {
      window.removeEventListener("resize", updatePosition);
      window.removeEventListener("scroll", updatePosition, true);
    };
  }, [isOpen, updatePosition]);

  useEffect(() => {
    if (!isOpen) return;
    function handleOutside(e: MouseEvent | KeyboardEvent) {
      if (e instanceof KeyboardEvent) {
        if (e.key === "Escape") {
          setPinned(false);
          setHovered(false);
        }
        return;
      }
      const target = e.target as Node;
      const inTrigger = wrapRef.current?.contains(target) ?? false;
      const inPopover = popoverRef.current?.contains(target) ?? false;
      if (!inTrigger && !inPopover) {
        setPinned(false);
        setHovered(false);
      }
    }
    document.addEventListener("mousedown", handleOutside);
    document.addEventListener("keydown", handleOutside);
    return () => {
      document.removeEventListener("mousedown", handleOutside);
      document.removeEventListener("keydown", handleOutside);
    };
  }, [isOpen]);

  return (
    <span
      ref={wrapRef}
      className="infotip-wrap"
      onMouseEnter={() => {
        cancelLeaveTimer();
        setHovered(true);
      }}
      onMouseLeave={scheduleHoverClose}
    >
      <button
        ref={buttonRef}
        type="button"
        className={`infotip-btn ${variant === "dark" ? "infotip-btn-dark" : ""}`}
        aria-label={label}
        aria-expanded={isOpen}
        aria-describedby={isOpen ? tipId : undefined}
        onClick={(e) => {
          e.stopPropagation();
          setPinned((prev) => !prev);
        }}
        onFocus={() => {
          cancelLeaveTimer();
          setHovered(true);
        }}
        onBlur={scheduleHoverClose}
      >
        <Info size={14} aria-hidden="true" />
      </button>

      {isOpen &&
        typeof document !== "undefined" &&
        createPortal(
          <span
            ref={popoverRef}
            id={tipId}
            role="tooltip"
            className="infotip-popover"
            style={
              coords
                ? { top: `${coords.top}px`, left: `${coords.left}px`, visibility: "visible" }
                : { top: 0, left: 0, visibility: "hidden" }
            }
            onMouseEnter={() => {
              cancelLeaveTimer();
              setHovered(true);
            }}
            onMouseLeave={scheduleHoverClose}
            onClick={(e) => e.stopPropagation()}
          >
            {title && <strong className="infotip-title">{title}</strong>}
            <span className="infotip-body">{children}</span>
          </span>,
          document.body,
        )}
    </span>
  );
}
