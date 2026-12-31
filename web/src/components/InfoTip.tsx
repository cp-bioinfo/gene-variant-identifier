import { useEffect, useId, useRef, useState, type ReactNode } from "react";
import { Info } from "lucide-react";

interface InfoTipProps {
  label: string;
  title?: string;
  children: ReactNode;
  align?: "left" | "center" | "right";
  variant?: "light" | "dark";
}

export function InfoTip({
  label,
  title,
  children,
  align = "center",
  variant = "light",
}: InfoTipProps) {
  const [hovered, setHovered] = useState(false);
  const [pinned, setPinned] = useState(false);
  const wrapRef = useRef<HTMLSpanElement>(null);
  const tipId = useId();
  const isOpen = hovered || pinned;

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
      if (wrapRef.current && !wrapRef.current.contains(e.target as Node)) {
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
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
    >
      <button
        type="button"
        className={`infotip-btn ${variant === "dark" ? "infotip-btn-dark" : ""}`}
        aria-label={label}
        aria-expanded={isOpen}
        aria-describedby={isOpen ? tipId : undefined}
        onClick={(e) => {
          e.stopPropagation();
          setPinned((prev) => !prev);
        }}
        onFocus={() => setHovered(true)}
        onBlur={() => setHovered(false)}
      >
        <Info size={14} aria-hidden="true" />
      </button>

      {isOpen && (
        <span
          id={tipId}
          role="tooltip"
          className={`infotip-popover infotip-${align}`}
          onClick={(e) => e.stopPropagation()}
        >
          {title && <strong className="infotip-title">{title}</strong>}
          <span className="infotip-body">{children}</span>
        </span>
      )}
    </span>
  );
}
