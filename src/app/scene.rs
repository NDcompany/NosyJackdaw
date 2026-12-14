//! Docs helper: drive the app from a script and save screenshots, for the user guide.
//!
//!   NOSYJACKDAW_SCRIPT="view:jobs; select:email-security-2026-12; shot:jobs.png; view:classify; job:industries; shot:classify.png" \
//!     nosyjackdaw-app
//!
//! Steps run one after another, separated by `;`. The app exits after the last step's screenshot.
//!
//!   view:<jobs|log|frames|classify|query|report|settings>
//!   select:<job id>             job:<job id>                  rules:<path>
//!   run                         sql:<text>                    checks:<csv>,<csv>
//!   score                       draw                          click:x,y
//!   move:x,y                    scroll:dy                     type:<text>
//!   key:<Enter|Tab|Escape>      theme:dark|light              wait:<frames>
//!   until:idle                  shot:<png path>
//!   bind:<view>=<job id>/<stage>   (adds a dataset to the Query tab)

use super::*;
use std::collections::VecDeque;

const INITIAL_WAIT_FRAMES: usize = 20;
const STEP_WAIT_FRAMES: usize = 6;
const UNTIL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

const KNOWN_COMMANDS: &[&str] = &[
    "view",
    "select",
    "job",
    "rules",
    "run",
    "sql",
    "bind",
    "checks",
    "score",
    "draw",
    "click",
    "pressclick",
    "move",
    "scroll",
    "type",
    "key",
    "theme",
    "wait",
    "until",
    "shot",
];

#[derive(Default)]
pub(super) struct Scene {
    steps: VecDeque<String>,
    wait: usize,
    /// Input events for the next frame (see `raw_input_hook`).
    pub(super) events: Vec<egui::Event>,
    pointer: egui::Pos2,
    release: Option<egui::PointerButton>,
    shot_path: Option<String>,
    until_started: Option<Instant>,
    started: bool,
}

pub(super) fn has_script() -> bool {
    !std::env::var("NOSYJACKDAW_SCRIPT")
        .unwrap_or_default()
        .trim()
        .is_empty()
}

pub(super) fn window_size_from_env() -> Option<[f32; 2]> {
    let raw = std::env::var("NOSYJACKDAW_WINDOW").ok()?;
    let (w, h) = raw.trim().split_once('x')?;
    let w = w.trim().parse::<f32>().ok()?;
    let h = h.trim().parse::<f32>().ok()?;
    if w > 0.0 && h > 0.0 {
        Some([w, h])
    } else {
        None
    }
}

/// Split and trim a `NOSYJACKDAW_SCRIPT` string into non-empty step strings.
pub(super) fn parse_steps(script: &str) -> VecDeque<String> {
    script
        .split(';')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Parse one step into `(command, argument)`, returning `Err` for unknown commands.
pub(super) fn parse_step(step: &str) -> Result<(&str, &str), String> {
    let (cmd, arg) = step.split_once(':').unwrap_or((step, ""));
    let cmd = cmd.trim();
    let arg = arg.trim();
    if KNOWN_COMMANDS.contains(&cmd) {
        Ok((cmd, arg))
    } else {
        Err(format!("scene: unknown step {step:?}"))
    }
}

impl NosyJackdawApp {
    /// Advance the scripted screenshot driver by one frame.
    pub(super) fn scene_tick(&mut self, ctx: &egui::Context) {
        ctx.request_repaint();

        if !self.scene.started {
            self.scene.started = true;
            let script = std::env::var("NOSYJACKDAW_SCRIPT").unwrap_or_default();
            self.scene.steps = parse_steps(&script);
            if self.scene.steps.is_empty() {
                return;
            }
            self.scene.wait = INITIAL_WAIT_FRAMES;
        }

        if let Some(shot) = ctx.input(|i| {
            i.raw.events.iter().find_map(|e| match e {
                egui::Event::Screenshot { image, .. } => Some(image.clone()),
                _ => None,
            })
        }) {
            if let Some(path) = self.scene.shot_path.take() {
                let _ = image::save_buffer(
                    &path,
                    shot.as_raw(),
                    shot.width() as u32,
                    shot.height() as u32,
                    image::ExtendedColorType::Rgba8,
                );
                if self.scene.steps.is_empty() {
                    std::process::exit(0);
                }
            }
        }

        if let Some(button) = self.scene.release.take() {
            self.scene.events.push(egui::Event::PointerButton {
                pos: self.scene.pointer,
                button,
                pressed: false,
                modifiers: Default::default(),
            });
            self.scene.wait = self.scene.wait.max(8);
        }

        if self.scene.shot_path.is_some() || self.scene.wait > 0 {
            self.scene.wait = self.scene.wait.saturating_sub(1);
            return;
        }

        let Some(step) = self.scene.steps.pop_front() else {
            return;
        };

        let (cmd, arg) = match parse_step(&step) {
            Ok(parsed) => parsed,
            Err(msg) => {
                eprintln!("{msg}");
                self.scene.wait = STEP_WAIT_FRAMES;
                return;
            }
        };
        let arg = arg.to_string();
        let mut wait = STEP_WAIT_FRAMES;

        match cmd {
            "view" => {
                let tab = match arg.as_str() {
                    "jobs" => Tab::Jobs,
                    "log" => Tab::Log,
                    "frames" => Tab::Frames,
                    "classify" => Tab::Classify,
                    "query" => Tab::Query,
                    "report" => Tab::Report,
                    "settings" => Tab::Settings,
                    _ => {
                        eprintln!("scene: unknown step {step:?}");
                        self.scene.wait = STEP_WAIT_FRAMES;
                        return;
                    }
                };
                self.switch_tab(tab, ctx);
            }
            "select" => {
                self.switch_tab(Tab::Jobs, ctx);
                self.select_job(&arg, ctx);
            }
            "job" => match self.tab {
                Tab::Log => {
                    self.log_job = arg;
                    self.refresh_log();
                }
                Tab::Frames => {
                    self.frames_job = arg;
                    self.load_frames(ctx);
                }
                Tab::Classify => {
                    self.classify_job = arg;
                    self.load_classify_counts(ctx);
                }
                Tab::Report => {
                    self.report_job = arg;
                }
                Tab::Jobs => {
                    self.select_job(&arg, ctx);
                }
                Tab::Query | Tab::Settings => {}
            },
            "rules" => {
                self.classify_rules = arg;
            }
            "run" => match self.tab {
                Tab::Classify => self.start_classify(ctx),
                Tab::Query => self.start_query(ctx),
                Tab::Report => self.start_report(ctx),
                _ => {}
            },
            "sql" => {
                self.query_sql = arg;
            }
            "bind" => {
                let parsed = arg.split_once('=').and_then(|(view, rest)| {
                    let (job, stage) = rest.split_once('/')?;
                    Some((view.trim(), job.trim(), stage.trim()))
                });
                match parsed {
                    Some((view, job, stage)) => self.query_datasets.push(DatasetBinding {
                        name: view.to_string(),
                        job: job.to_string(),
                        stage: stage.to_string(),
                    }),
                    None => eprintln!("scene: unknown step {step:?}"),
                }
            }
            "checks" => {
                self.hc_checks = arg
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
                    .collect();
            }
            "score" => self.start_score(ctx),
            "draw" => self.start_draw(ctx),
            "click" => {
                if let Some(p) = parse_pos(&arg) {
                    self.scene.pointer = p;
                    self.scene.events.push(egui::Event::PointerMoved(p));
                    self.scene.steps.push_front(format!("pressclick:{arg}"));
                    wait = 2;
                }
            }
            "pressclick" | "move" => {
                if let Some(p) = parse_pos(&arg) {
                    self.scene.pointer = p;
                    self.scene.events.push(egui::Event::PointerMoved(p));
                    if cmd == "pressclick" {
                        self.scene.events.push(egui::Event::PointerButton {
                            pos: p,
                            button: egui::PointerButton::Primary,
                            pressed: true,
                            modifiers: Default::default(),
                        });
                        self.scene.release = Some(egui::PointerButton::Primary);
                        wait = 0;
                    }
                }
            }
            "scroll" => {
                let dy: f32 = arg.parse().unwrap_or(-200.0);
                self.scene.events.push(egui::Event::MouseWheel {
                    unit: egui::MouseWheelUnit::Point,
                    delta: egui::vec2(0.0, dy),
                    modifiers: Default::default(),
                });
            }
            "type" => {
                self.scene.events.push(egui::Event::Text(arg));
            }
            "key" => {
                if let Some(key) = egui::Key::from_name(&arg) {
                    for pressed in [true, false] {
                        self.scene.events.push(egui::Event::Key {
                            key,
                            physical_key: None,
                            pressed,
                            repeat: false,
                            modifiers: Default::default(),
                        });
                    }
                }
            }
            "theme" => {
                let pref = if arg == "light" {
                    ThemePreference::Light
                } else {
                    ThemePreference::Dark
                };
                ctx.set_theme(pref);
            }
            "wait" => {
                wait = arg.parse().unwrap_or(30);
            }
            "until" => {
                if arg == "idle" {
                    let started = *self.scene.until_started.get_or_insert_with(Instant::now);
                    let done = !self.has_active_worker() || started.elapsed() >= UNTIL_IDLE_TIMEOUT;
                    if done {
                        self.scene.until_started = None;
                        wait = STEP_WAIT_FRAMES;
                    } else {
                        self.scene.steps.push_front(step);
                        wait = 10;
                    }
                } else {
                    eprintln!("scene: unknown step {step:?}");
                }
            }
            "shot" => {
                self.scene.shot_path = Some(arg);
                ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot(Default::default()));
                wait = 0;
            }
            _ => eprintln!("scene: unknown step {step:?}"),
        }

        self.scene.wait = wait;
    }
}

fn parse_pos(arg: &str) -> Option<egui::Pos2> {
    let (x, y) = arg.split_once(',')?;
    Some(egui::pos2(x.trim().parse().ok()?, y.trim().parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_steps_splits_trims_and_skips_empty() {
        let steps = parse_steps("  view:jobs ; ; select: alpha-study ;  shot:out.png ; ");
        assert_eq!(
            steps.into_iter().collect::<Vec<_>>(),
            vec!["view:jobs", "select: alpha-study", "shot:out.png"]
        );
    }

    #[test]
    fn parse_step_handles_commands_and_rejects_unknown() {
        assert_eq!(parse_step("view: classify").unwrap(), ("view", "classify"));
        assert_eq!(parse_step("run").unwrap(), ("run", ""));
        assert_eq!(
            parse_step("sql: SELECT * FROM dns").unwrap(),
            ("sql", "SELECT * FROM dns")
        );
        let err = parse_step("bogus:123").unwrap_err();
        assert!(err.contains("scene: unknown step"));
    }
}
