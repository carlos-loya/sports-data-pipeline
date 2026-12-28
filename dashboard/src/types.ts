export type Sport = "soccer" | "nba" | "nfl";

export interface Game {
  sport: Sport; league: string; season: string; game_id: string; date: string; kickoff: string | null;
  stage: string; status: "played" | "scheduled" | "awaiting"; home: string; away: string; neutral: boolean;
  home_score: number | null; away_score: number | null;
  p_home: number | null; p_draw: number | null; p_away: number | null; margin: number | null;
  odds_home: number | null; odds_draw: number | null; odds_away: number | null; odds_kind: string | null;
  spread: number | null; total_line: number | null; p_model_home: number | null;
}

export interface Flag {
  game_id: string; kind: "market" | "luck" | "rest" | "strength" | "thin"; team: string | null;
  weight: number; n: number; z: number | null; noise: "solid" | "maybe" | "noise" | "fact";
  short: string; detail: string; stat: string;
}

export interface TeamSeason {
  sport: Sport; league: string; season: string; team: string; played: number; wins: number; draws: number;
  losses: number; points: number; pf: number; pa: number; rating: number; rating_se: number;
  performance: number | null; performance_n: number; priced: number; market_points: number | null;
  actual_on_priced: number | null; market_z: number | null; results_minus_play: number | null;
  [metric: string]: string | number | null;
}

export interface TeamGame {
  game_id: string; season: string; date: string; stage: string; team: string; opponent: string;
  is_home: boolean; neutral: boolean; pf: number; pa: number; result: "W" | "D" | "L";
  points: number; exp_points: number | null; exp_var: number | null; rest_days: number | null;
  opponent_rating: number | null;
}

export interface Meta {
  builtAt: string; today: string;
  leagues: { sport: Sport; league: string; seasons: string[] }[];
  teams: { sport: Sport; league: string; season: string; team: string }[];
  issues: { sport: Sport; severity: string; count: number; message: string }[];
}

export interface Home { games: Game[]; flags: Flag[]; latest: Game[] }

export interface GameView {
  game: Game; flags: Flag[]; teams: TeamSeason[]; league: TeamSeason[];
  form: { home: TeamGame[]; away: TeamGame[] };
  split: { team: string; venue: "home" | "away"; played: number; w: number; d: number; l: number; pf: number; pa: number }[];
  rest: { home: number | null; away: number | null };
  meetings: Game[];
}

export interface TeamView {
  team: TeamSeason | null; league: TeamSeason[]; games: TeamGame[]; upcoming: Game[]; seasons: string[];
}

export interface Bin { league: string; outcome: string; bin: number; n: number; predicted: number; actual: number; low: number; high: number }
export interface Score {
  league: string; games: number; outcomes: number; seasons: number; brier: number; base_brier: number;
  log_loss: number; base_log_loss: number; margin: number; closing_share: number; home_rate: number; draw_rate: number | null;
}
export interface Market { bins: Bin[]; scores: Score[] }

export interface Coverage {
  sport: Sport; league: string; season: string; played: number; regular: number; upcoming: number;
  with_odds: number; with_stats: number; with_xg: number; first: string | null; last: string | null;
}
export interface Lineage {
  game_id: string; home: string; away: string;
  layers: { layer: "Bronze" | "Silver" | "Gold"; what: string; where: string; ran_at: string; columns?: number;
    rows: { table: string; values: Record<string, string | number | boolean | null> }[] }[];
}
export interface DataView {
  lineage: Lineage | null; coverage: Coverage[]; issues: Meta["issues"];
  freshness: { sport: Sport; fetched_at: string }[];
}
