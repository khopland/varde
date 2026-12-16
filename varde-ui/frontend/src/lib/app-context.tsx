import * as React from 'react';
import { getAuthToken, setAuthToken } from '@/api/client';

export type Theme = 'light' | 'dark' | 'system';

interface AppContextValue {
  theme: Theme;
  setTheme: (theme: Theme) => void;
  refreshMs: number;
  setRefreshMs: (ms: number) => void;
  hasToken: boolean;
  saveToken: (token: string) => void;
  selectedTaskId: number | null;
  setSelectedTaskId: (id: number | null) => void;
  commandOpen: boolean;
  setCommandOpen: (open: boolean) => void;
}

const AppContext = React.createContext<AppContextValue | null>(null);

const THEME_KEY = 'varde_ui_theme';

function resolveInitialTheme(): Theme {
  try {
    const stored = localStorage.getItem(THEME_KEY);
    if (stored === 'light' || stored === 'dark' || stored === 'system') return stored;
  } catch {
    // ignore
  }
  return 'dark';
}

export function AppProvider({ children }: { children: React.ReactNode }) {
  const [theme, setThemeState] = React.useState<Theme>(resolveInitialTheme);
  const [refreshMs, setRefreshMs] = React.useState<number>(3000);
  const [hasToken, setHasToken] = React.useState<boolean>(() => Boolean(getAuthToken()));
  const [selectedTaskId, setSelectedTaskId] = React.useState<number | null>(null);
  const [commandOpen, setCommandOpen] = React.useState<boolean>(false);

  const setTheme = React.useCallback((next: Theme) => {
    setThemeState(next);
    try {
      localStorage.setItem(THEME_KEY, next);
    } catch {
      // ignore
    }
  }, []);

  React.useEffect(() => {
    const root = document.documentElement;
    const prefersDark = window.matchMedia?.('(prefers-color-scheme: dark)').matches ?? true;
    const isDark = theme === 'dark' || (theme === 'system' && prefersDark);
    root.classList.toggle('dark', isDark);
  }, [theme]);

  React.useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setCommandOpen((prev) => !prev);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, []);

  const saveToken = React.useCallback((token: string) => {
    setAuthToken(token);
    setHasToken(Boolean(token.trim()));
  }, []);

  const value = React.useMemo<AppContextValue>(
    () => ({
      theme,
      setTheme,
      refreshMs,
      setRefreshMs,
      hasToken,
      saveToken,
      selectedTaskId,
      setSelectedTaskId,
      commandOpen,
      setCommandOpen,
    }),
    [theme, setTheme, refreshMs, hasToken, saveToken, selectedTaskId, commandOpen],
  );

  return <AppContext.Provider value={value}>{children}</AppContext.Provider>;
}

export function useAppContext(): AppContextValue {
  const ctx = React.useContext(AppContext);
  if (!ctx) throw new Error('useAppContext must be used inside AppProvider');
  return ctx;
}
