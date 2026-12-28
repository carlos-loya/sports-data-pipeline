// The shapes the server sends and the page draws.
export type Outcome = "W" | "D" | "L";

export interface LeagueSeason { league: string; season: string; tournament: string }
export interface Meta { loadedAt: string; seasons: LeagueSeason[] }

export interface TableRow {
  rank: number; team: string; played: number; wins: number; draws: number; losses: number;
  goalsFor: number; goalsAgainst: number; goalDifference: number; points: number;
  xgFor: number | null; xgAgainst: number | null;
  form: { outcome: Outcome; date: string; label: string }[];
}

export interface Match {
  id: string; date: string; stage: string; round: string | null; home: string; away: string;
  homeGoals: number | null; awayGoals: number | null; status: string;
  stats: Record<string, number | null> | null;
  /** Closing decimal odds (market average, else Pinnacle). Known only at kickoff. */
  odds: { book: string; home: number; draw: number; away: number } | null;
}

export interface PointsStep { team: string; match: number; points: number; date: string }

export interface Trend {
  season: string; matches: number; goalsPerMatch: number;
  homeWin: number; draw: number; awayWin: number; complete: boolean;
}

export interface LeagueView {
  table: TableRow[]; results: Match[]; playoffs: Match[]; awaiting: Match[]; upcoming: Match[];
  race: PointsStep[]; trends: Trend[];
}

export interface Coverage {
  league: string; season: string; tournament: string; played: number; playoff: number;
  upcoming: number; missing: number; withStats: number; withXg: number; withOdds: number; checked: number;
}
export interface Finding { check: string; severity: string; league: string; season: string; detail: string }
export interface Source { league: string; source: string; fetchedAt: string; files: number; rows: number }
export interface Health { loadedAt: string; coverage: Coverage[]; findings: Finding[]; sources: Source[] }
