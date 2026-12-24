import { useState, useEffect, Children } from "react";
import { BrandLogo } from "@/components/BrandLogo";
import { useTranslation } from "react-i18next";
import { Toaster } from "@/components/ui/sonner";
import { toast } from "sonner";
import { Tooltip, TooltipTrigger, TooltipContent, TooltipProvider } from "@/components/ui/tooltip";
import {
  TimezoneProvider,
  useTimezone,
} from "@/contexts/TimezoneContext";
import { ThemeProvider, useTheme } from "@/contexts/ThemeContext";
import { ClaudeTerminalPage, type ClaudeNavRequest } from "@/pages/ClaudeTerminalPage";
import { useClaudeNav } from "@/hooks/useClaudeNav";
import { ClaudeSchedulesPanel } from "@/components/ClaudeSchedulesPanel";
import { currentPushSubscription, disablePush, enablePush, pushSupported, renameClaudeProject } from "@/api/claude";
import { AuthProvider, useAuth } from "@/contexts/AuthContext";
import { LoginPage } from "@/pages/LoginPage";
import { LogOut, User, Sun, Moon, ChevronDown, ChevronRight, FolderPlus, Plus, MessageSquare, Monitor, Wrench, Pencil, Bell, BellOff, CalendarClock } from "lucide-react";

function SidebarClock() {
  const { timezone } = useTimezone();

  const formatTime = () => {
    const now = new Date();
    const opts: Intl.DateTimeFormatOptions = {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: true,
      timeZone: timezone === "UTC" ? "UTC" : undefined,
    };
    return now.toLocaleTimeString(undefined, opts);
  };

  const [time, setTime] = useState(formatTime);

  useEffect(() => {
    const id = setInterval(() => setTime(formatTime()), 1000);
    return () => clearInterval(id);
  });

  return (
    <span className="text-[10px] text-muted-foreground tabular-nums">{time}</span>
  );
}

function useCollapsed(key: string, initial = false): [boolean, () => void] {
  const storageKey = `loom:nav:collapsed:${key}`;
  const [collapsed, setCollapsed] = useState<boolean>(() => {
    const v = localStorage.getItem(storageKey);
    return v === null ? initial : v === "1";
  });
  const toggle = () =>
    setCollapsed((c) => {
      localStorage.setItem(storageKey, c ? "0" : "1");
      return !c;
    });
  return [collapsed, toggle];
}

/** A sidebar section whose items can be collapsed (state kept per browser). */
function SidebarGroup({
  id,
  label,
  icon: Icon,
  action,
  children,
}: {
  id: string;
  label: string;
  icon?: React.ComponentType<{ className?: string }>;
  action?: React.ReactNode;
  children: React.ReactNode;
}) {
  const [collapsed, toggle] = useCollapsed(id);
  const items = Children.toArray(children).filter(Boolean);
  return (
    <div className="space-y-0.5">
      <div className="group flex items-center">
        <button
          type="button"
          onClick={toggle}
          aria-expanded={!collapsed}
          className="flex h-7 min-w-0 flex-1 items-center gap-1.5 rounded-md px-2 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground/80 hover:text-foreground"
        >
          {collapsed ? <ChevronRight className="h-3 w-3 shrink-0" /> : <ChevronDown className="h-3 w-3 shrink-0" />}
          {Icon && <Icon className="h-3.5 w-3.5 shrink-0" />}
          <span className="truncate">{label}</span>
        </button>
        {action}
      </div>
      {!collapsed && items}
    </div>
  );
}

/** Compact row for a conversation or project in the sidebar. */
function SidebarRow({
  label,
  active,
  onClick,
  dot,
  indent = 0,
  leading,
  trailing,
  reserve = 0,
}: {
  label: string;
  active: boolean;
  onClick: () => void;
  dot?: string;
  indent?: number;
  leading?: React.ReactNode;
  trailing?: React.ReactNode;
  /** Space (px) kept free on the right for the trailing controls. */
  reserve?: number;
}) {
  return (
    <div className="group relative flex items-center" style={{ paddingLeft: indent }}>
      <button
        type="button"
        onClick={onClick}
        style={reserve ? { paddingRight: reserve } : undefined}
        className={`flex h-8 min-w-0 flex-1 items-center gap-2 rounded-md px-3 text-left text-[13px] transition-colors ${
          active ? "bg-accent text-foreground" : "text-muted-foreground hover:bg-accent/50 hover:text-foreground"
        }`}
      >
        {leading}
        {dot && <span className={`h-1.5 w-1.5 shrink-0 rounded-full ${dot}`} />}
        <span className="truncate">{label}</span>
      </button>
      {trailing}
    </div>
  );
}

const SESSION_DOT: Record<string, string> = {
  IDLE: "bg-success/70",
  RUNNING: "bg-primary animate-pulse",
  WAITING_APPROVAL: "bg-warning animate-pulse",
  CLOSED: "bg-muted-foreground/30",
  FAILED: "bg-destructive",
};

const MAX_CHATS_PER_DEVICE = 15;

function SidebarItem({
  icon: Icon,
  label,
  active,
  onClick,
  disabled,
  badge,
  count,
}: {
  icon: React.ComponentType<{ className?: string }>;
  label: string;
  active: boolean;
  onClick: () => void;
  disabled?: boolean;
  badge?: string;
  count?: number;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      disabled={disabled}
      className={`relative flex w-full items-center gap-3 rounded-md px-3 py-2 text-sm whitespace-nowrap transition-colors ${
        disabled
          ? "text-muted-foreground/50 cursor-not-allowed"
          : active
            ? "bg-accent text-foreground"
            : "text-muted-foreground hover:bg-accent/50 hover:text-accent-foreground"
      }`}
    >
      {active && <span className="absolute left-0 top-1.5 bottom-1.5 w-0.5 rounded-full bg-primary" />}
      <Icon className="h-4 w-4 shrink-0" />
      <span className="truncate">{label}</span>
      {badge && <span className="text-[10px] italic shrink-0">{badge}</span>}
      {typeof count === "number" && (
        <span className="ml-auto shrink-0 font-mono text-[10px] tabular-nums text-muted-foreground">{count}</span>
      )}
    </button>
  );
}

function AppContent() {
  const { t } = useTranslation();
  const { isAuthenticated, isLoading, user, logout, hasScope } = useAuth();
  const { theme, toggleTheme } = useTheme();

  const [navOpen, setNavOpen] = useState(false); // mobile drawer
  // Claude device conversations: which project/device the page shows, and the last sidebar click.
  const [claudeProject, setClaudeProject] = useState<string | null>(null);
  const [claudeDevice, setClaudeDevice] = useState<string | null>(null);
  const [claudeRequest, setClaudeRequest] = useState<ClaudeNavRequest | null>(null);
  const [expandedProjects, setExpandedProjects] = useState<Set<string>>(new Set());

  const canClaude = isAuthenticated && hasScope("admin:write");
  const claudeNav = useClaudeNav(canClaude);
  const [showSchedules, setShowSchedules] = useState(false);
  const [pushOn, setPushOn] = useState(false);
  const [pushBusy, setPushBusy] = useState(false);
  useEffect(() => {
    const key = claudeNav.vapidKey;
    if (!key || !pushSupported() || Notification.permission !== "granted") return;
    currentPushSubscription(key).then((x) => setPushOn(!!x)).catch(() => setPushOn(false));
  }, [claudeNav.vapidKey]);
  const togglePush = async () => {
    const key = claudeNav.vapidKey;
    if (!key) return;
    setPushBusy(true);
    try {
      if (pushOn) {
        await disablePush();
        setPushOn(false);
        toast.success("Notifications off for this device");
      } else {
        await enablePush(key);
        setPushOn(true);
        toast.success("Notifications on: approvals and finished turns will alert this device");
      }
    } catch (e) {
      toast.error((e as Error).message);
    } finally {
      setPushBusy(false);
    }
  };

  if (isLoading) {
    return (
      <div className="min-h-screen bg-background flex items-center justify-center">
        <p className="text-muted-foreground">{t("common.loading")}</p>
      </div>
    );
  }

  if (window.location.pathname === "/oauth/callback" && isAuthenticated) {
    const returnPath = sessionStorage.getItem("loom_link_return_url") || "/";
    window.location.replace(returnPath);
    return null;
  }

  if (!isAuthenticated) {
    return <LoginPage />;
  }

  // ---- sidebar navigation helpers ----
  const go = () => setNavOpen(false);
  const projectNames = Array.from(new Set(claudeNav.sessions.map((x) => x.folder || "").filter(Boolean))).sort((a, b) =>
    a.localeCompare(b),
  );
  const devices = claudeNav.workers.length
    ? claudeNav.workers
    : Array.from(new Set(claudeNav.sessions.map((x) => x.worker_id))).map((id) => ({ worker_id: id, online: false }));
  const nonce = () => Date.now();
  const openProject = (name: string) => {
    setClaudeProject(name);
    setClaudeDevice(null);
    setClaudeRequest(null);
    go();
  };
  const toggleProject = (name: string) =>
    setExpandedProjects((prev) => {
      const next = new Set(prev);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });
  const newProject = () => {
    const name = window.prompt(t("nav.newProjectPrompt"))?.trim();
    if (!name) return;
    setClaudeProject(name);
    setClaudeDevice(null);
    setClaudeRequest({ nonce: nonce(), newSession: true });
    go();
  };
  const newProjectChat = (name: string) => {
    setClaudeProject(name);
    setClaudeDevice(null);
    setClaudeRequest({ nonce: nonce(), newSession: true });
    go();
  };
  const renameProject = async (name: string) => {
    const next = window.prompt(t("nav.renameProjectPrompt"), name)?.trim();
    if (!next || next === name) return;
    try {
      const r = await renameClaudeProject(name, next);
      const folder = r.folder ?? next;
      if (claudeProject === name) setClaudeProject(folder);
      setExpandedProjects((prev) => {
        if (!prev.has(name)) return prev;
        const s = new Set(prev);
        s.delete(name);
        s.add(folder);
        return s;
      });
      await claudeNav.refresh();
      toast.success(t("nav.projectRenamed", { name: folder }));
    } catch (e) {
      toast.error((e as Error).message);
    }
  };
  const openDevice = (id: string) => {
    setClaudeDevice(id);
    setClaudeProject(null);
    setClaudeRequest(null);
    go();
  };
  const newChat = (id: string) => {
    setClaudeDevice(id);
    setClaudeProject(null);
    setClaudeRequest({ nonce: nonce(), newSession: true });
    go();
  };
  const openClaudeSession = (id: string, project: string | null, device: string | null) => {
    setClaudeProject(project);
    setClaudeDevice(device);
    setClaudeRequest({ nonce: nonce(), sessionId: id });
    go();
  };

  return (
    <div className="h-dvh bg-background flex overflow-hidden">
      {/* Mobile: backdrop behind the drawer */}
      {navOpen && (
        <button
          type="button"
          aria-label="Close menu"
          className="fixed inset-0 z-30 bg-black/40 md:hidden"
          onClick={() => setNavOpen(false)}
        />
      )}
      {/* Sidebar: a slide-in drawer below md, a fixed column above */}
      <aside
        className={`fixed inset-y-0 left-0 z-40 w-72 border-r bg-card flex flex-col shrink-0 h-dvh overflow-hidden
          transition-transform duration-200 ease-out pt-[env(safe-area-inset-top)] pb-[env(safe-area-inset-bottom)]
          ${navOpen ? "translate-x-0 shadow-xl" : "-translate-x-full"}
          md:static md:z-auto md:w-64 md:translate-x-0 md:shadow-none md:pt-0 md:pb-0`}
      >
        <div className="flex h-16 shrink-0 items-center border-b px-4">
          <BrandLogo />
        </div>
        {/* Scrolling part: projects, conversations */}
        <nav className="flex-1 min-h-0 overflow-y-auto overscroll-contain p-2 space-y-3">
          {claudeNav.available && (
            <SidebarGroup
              id="projects"
              label={t("nav.sections.projects")}
              action={
                <button
                  type="button"
                  onClick={newProject}
                  className="flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground"
                  aria-label={t("nav.newProject")}
                  title={t("nav.newProject")}
                >
                  <FolderPlus className="h-3.5 w-3.5" />
                </button>
              }
            >
              {projectNames.length === 0 && (
                <div className="px-3 py-1 text-xs text-muted-foreground/70">{t("nav.noProjects")}</div>
              )}
              {projectNames.map((name) => {
                const open = expandedProjects.has(name);
                const inProject = claudeNav.sessions.filter((x) => x.folder === name);
                return (
                  <div key={name}>
                    <SidebarRow
                      label={name}
                      active={claudeProject === name && !claudeRequest?.sessionId}
                      onClick={() => openProject(name)}
                      reserve={76}
                      leading={
                        <span
                          role="button"
                          tabIndex={0}
                          aria-label={open ? "Collapse" : "Expand"}
                          onClick={(e) => {
                            e.stopPropagation();
                            toggleProject(name);
                          }}
                          onKeyDown={(e) => {
                            if (e.key === "Enter") {
                              e.stopPropagation();
                              toggleProject(name);
                            }
                          }}
                          className="-ml-1 flex h-5 w-5 shrink-0 items-center justify-center rounded hover:bg-accent"
                        >
                          {open ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />}
                        </span>
                      }
                      trailing={
                        <>
                          <span className="pointer-events-none absolute right-14 text-[10px] text-muted-foreground/70 tabular-nums">
                            {inProject.length}
                          </span>
                          <button
                            type="button"
                            onClick={() => void renameProject(name)}
                            className="absolute right-7 flex h-6 w-6 items-center justify-center rounded text-muted-foreground hover:bg-accent hover:text-foreground"
                            aria-label={t("nav.renameProject")}
                            title={t("nav.renameProject")}
                          >
                            <Pencil className="h-3 w-3" />
                          </button>
                          <button
                            type="button"
                            onClick={() => newProjectChat(name)}
                            className="absolute right-1 flex h-6 w-6 items-center justify-center rounded text-muted-foreground hover:bg-accent hover:text-foreground"
                            aria-label={t("nav.newChat")}
                            title={t("nav.newChat")}
                          >
                            <Plus className="h-3.5 w-3.5" />
                          </button>
                        </>
                      }
                    />
                    {open &&
                      inProject.slice(0, MAX_CHATS_PER_DEVICE).map((x) => (
                        <SidebarRow
                          key={x.session_id}
                          indent={16}
                          label={x.title || "Untitled"}
                          dot={SESSION_DOT[x.status]}
                          active={claudeRequest?.sessionId === x.session_id}
                          onClick={() => openClaudeSession(x.session_id, name, null)}
                        />
                      ))}
                  </div>
                );
              })}
            </SidebarGroup>
          )}

          {claudeNav.available && (
            <SidebarGroup
              id="conversations"
              label={t("nav.sections.conversations")}
              action={
                <button
                  type="button"
                  onClick={() => newChat((devices.find((w) => w.online) ?? devices[0])?.worker_id ?? "loom-worker-1")}
                  className="flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground"
                  aria-label={t("nav.newChat")}
                  title={t("nav.newChat")}
                >
                  <Plus className="h-3.5 w-3.5" />
                </button>
              }
            >
              {devices.map((w) => {
                const chats = claudeNav.sessions.filter((x) => x.worker_id === w.worker_id && !x.folder);
                return (
                  <div key={w.worker_id} className="space-y-0.5">
                    <SidebarRow
                      label={`Claude device · ${w.worker_id}`}
                      dot={w.online ? "bg-success" : "bg-muted-foreground/40"}
                      leading={<Monitor className="h-3.5 w-3.5 shrink-0" />}
                      active={claudeDevice === w.worker_id && claudeProject === null && !claudeRequest?.sessionId}
                      onClick={() => openDevice(w.worker_id)}
                      reserve={32}
                      trailing={
                        <button
                          type="button"
                          onClick={() => newChat(w.worker_id)}
                          className="absolute right-1 flex h-6 w-6 items-center justify-center rounded text-muted-foreground hover:bg-accent hover:text-foreground"
                          aria-label={t("nav.newChat")}
                          title={t("nav.newChat")}
                        >
                          <Plus className="h-3.5 w-3.5" />
                        </button>
                      }
                    />
                    {chats.slice(0, MAX_CHATS_PER_DEVICE).map((x) => (
                      <SidebarRow
                        key={x.session_id}
                        indent={12}
                        label={x.title || "Untitled"}
                        dot={SESSION_DOT[x.status]}
                        active={claudeRequest?.sessionId === x.session_id}
                        onClick={() => openClaudeSession(x.session_id, null, w.worker_id)}
                      />
                    ))}
                    {chats.length > MAX_CHATS_PER_DEVICE && (
                      <button
                        type="button"
                        onClick={() => openDevice(w.worker_id)}
                        className="ml-3 px-3 py-1 text-xs text-muted-foreground hover:text-foreground"
                      >
                        {t("nav.showAll", { count: chats.length })}
                      </button>
                    )}
                    {chats.length === 0 && (
                      <div className="pl-6 pr-3 py-1 text-xs text-muted-foreground/70">
                        <MessageSquare className="mr-1 inline h-3 w-3" />
                        {t("nav.noChats")}
                      </div>
                    )}
                  </div>
                );
              })}
            </SidebarGroup>
          )}
        </nav>

        {/* Pinned to the bottom: operations */}
        <div className="shrink-0 border-t p-2 space-y-0.5">
          {claudeNav.available && (
            <>
              <div className="flex items-center gap-1.5 px-2 pt-0.5 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground/80">
                <Wrench className="h-3 w-3" /> {t("nav.sections.ops")}
              </div>
              <div className="grid grid-cols-2 gap-1">
                {claudeNav.available && (
                  <SidebarItem icon={CalendarClock} label={t("nav.schedules")} active={showSchedules} onClick={() => setShowSchedules(true)} />
                )}
                {claudeNav.available && claudeNav.vapidKey && pushSupported() && (
                  <SidebarItem
                    icon={pushOn ? Bell : BellOff}
                    label={pushOn ? t("nav.notificationsOn") : t("nav.notificationsOff")}
                    active={pushOn}
                    disabled={pushBusy}
                    onClick={() => void togglePush()}
                  />
                )}
              </div>
            </>
          )}
        </div>
        <div className="p-2 border-t space-y-1">
          {user && (
            <TooltipProvider>
              <Tooltip>
                <TooltipTrigger asChild>
                  <div className="px-3 py-1 flex items-center gap-2 min-w-0">
                    <User className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                    <span className="text-xs text-muted-foreground truncate">
                      {user.username || "User"}
                    </span>
                  </div>
                </TooltipTrigger>
                <TooltipContent side="top" sideOffset={4}>
                  {user.username || "User"}
                </TooltipContent>
              </Tooltip>
            </TooltipProvider>
          )}
          <SidebarItem
            icon={LogOut}
            label={t("common.signOut")}
            active={false}
            onClick={() => {
              logout();
            }}
          />
          <div className="px-3 py-1 flex items-center justify-end gap-2">
            <span className="inline-flex items-center rounded-full border border-border bg-input-bg px-2 py-0.5">
              <SidebarClock />
            </span>
            <span className="inline-flex items-center rounded-full border border-border bg-input-bg px-2 py-0.5 text-[10px] text-muted-foreground">
              v{__APP_VERSION__}
            </span>
            <button
              type="button"
              onClick={toggleTheme}
              className="text-muted-foreground hover:text-foreground transition-colors"
              title={t("common.changeTheme")}
            >
              {theme === "light" ? <Moon className="h-3.5 w-3.5" /> : <Sun className="h-3.5 w-3.5" />}
            </button>
            <button
              type="button"
              onClick={() => {
                logout();
              }}
              className="text-muted-foreground hover:text-foreground transition-colors"
              title={t("common.signOut")}
            >
              <LogOut className="h-3.5 w-3.5" />
            </button>
          </div>
        </div>
      </aside>

      {/* Main content: the Claude terminal */}
      <div className="flex-1 min-w-0 flex flex-col overflow-hidden">
        <main className="flex flex-1 w-full min-h-0 flex-col">
          {canClaude ? (
            <ClaudeTerminalPage project={claudeProject} device={claudeDevice} request={claudeRequest} onOpenNav={() => setNavOpen(true)} />
          ) : (
            <div className="flex flex-1 items-center justify-center p-8 text-sm text-muted-foreground">
              This account cannot open Claude sessions.
            </div>
          )}
        </main>
      </div>

      {showSchedules && (
        <ClaudeSchedulesPanel
          onClose={() => {
            setShowSchedules(false);
            void claudeNav.refresh();
          }}
          currentSessionId={claudeRequest?.sessionId ?? null}
          cwd={undefined}
          model={undefined}
          onOpenSession={(id) => {
            const x = claudeNav.sessions.find((c) => c.session_id === id);
            openClaudeSession(id, x?.folder || null, x?.folder ? null : (x?.worker_id ?? null));
          }}
        />
      )}
      <Toaster />
    </div>
  );
}

export default function App() {
  return (
    <AuthProvider>
      <ThemeProvider>
        <TimezoneProvider>
          <TooltipProvider>
            <AppContent />
          </TooltipProvider>
        </TimezoneProvider>
      </ThemeProvider>
    </AuthProvider>
  );
}