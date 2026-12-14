//! Desktop GUI built with eframe and egui.

#[path = "scene.rs"]
mod scene;

use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use eframe::egui::{
    self, Color32, RichText, ScrollArea, TextEdit, ThemePreference, ViewportBuilder,
};

use super::{
    available_query_stages, build_report, format_cell, list_report_specs, load_classify_counts,
    load_frame_overview, load_job_detail, load_rows, open_folder, pause, report_dir, resume,
    run_classify_job, run_handcheck_apply, run_handcheck_draw, run_handcheck_score, run_query,
    start, stop, tail, AppPaths, ClassCounts, ClassifyRun, DatasetBinding, FrameOverview,
    HandcheckScoreReport, JobDetail, JobRow, QueryResult, StageProgress,
};

const ICON_PNG: &[u8] = include_bytes!("../../assets/logo/logo-256.png");
const REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const LOG_LINES: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Jobs,
    Log,
    Frames,
    Classify,
    Query,
    Report,
    Settings,
}

/// Launch the NosyJackdaw desktop window.
pub fn run() -> Result<(), String> {
    let scripted = scene::has_script();
    let size = if scripted {
        scene::window_size_from_env().unwrap_or([1280.0, 800.0])
    } else {
        [1100.0, 720.0]
    };

    let mut viewport = ViewportBuilder::default()
        .with_title("NosyJackdaw")
        .with_app_id("nosyjackdaw")
        .with_inner_size(size);
    if let Some(icon) = load_window_icon() {
        viewport = viewport.with_icon(Arc::new(icon));
    }

    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    eframe::run_native(
        "NosyJackdaw",
        options,
        Box::new(move |cc| {
            cc.egui_ctx.set_theme(ThemePreference::System);
            Ok(Box::new(NosyJackdawApp::new(scripted)))
        }),
    )
    .map_err(|err| format!("failed to launch GUI: {err}"))
}

fn load_window_icon() -> Option<egui::IconData> {
    let img = image::load_from_memory_with_format(ICON_PNG, image::ImageFormat::Png).ok()?;
    let rgba = img.into_rgba8();
    let (width, height) = rgba.dimensions();
    Some(egui::IconData {
        rgba: rgba.into_raw(),
        width,
        height,
    })
}

struct NosyJackdawApp {
    paths: AppPaths,
    settings_draft: AppPaths,
    settings_status: Option<Result<String, String>>,
    scripted: bool,
    scene: scene::Scene,
    tab: Tab,
    jobs: Vec<JobRow>,
    jobs_last_refresh: Option<Instant>,
    jobs_status: Option<Result<String, String>>,
    selected_job: Option<String>,
    job_detail_rx: Option<Receiver<Result<JobDetail, String>>>,
    job_detail: Option<Result<JobDetail, String>>,
    log_job: String,
    log_text: String,
    log_error: Option<String>,
    log_last_refresh: Option<Instant>,
    frames_job: String,
    frames_rx: Option<Receiver<Result<FrameOverview, String>>>,
    frames_result: Option<Result<FrameOverview, String>>,
    classify_job: String,
    classify_rules: String,
    classify_st_files: Vec<PathBuf>,
    classify_rx: Option<Receiver<Result<ClassifyRun, String>>>,
    classify_counts_rx: Option<Receiver<Result<ClassCounts, String>>>,
    classify_counts: Vec<(String, u64)>,
    classify_status: Option<Result<String, String>>,
    hc_n: usize,
    hc_seed: u64,
    hc_out: String,
    hc_exclude_csvs: Vec<PathBuf>,
    hc_exclude_lists: Vec<PathBuf>,
    hc_full_classes: String,
    hc_draw_rx: Option<Receiver<Result<usize, String>>>,
    hc_draw_status: Option<Result<String, String>>,
    hc_checks: Vec<PathBuf>,
    hc_pass: usize,
    hc_of: usize,
    hc_score_rx: Option<Receiver<Result<HandcheckScoreReport, String>>>,
    hc_score_result: Option<Result<HandcheckScoreReport, String>>,
    hc_apply_rx: Option<Receiver<Result<(u64, u64), String>>>,
    hc_apply_status: Option<Result<String, String>>,
    query_sql: String,
    query_datasets: Vec<DatasetBinding>,
    query_max_rows: usize,
    query_rx: Option<Receiver<Result<QueryResult, String>>>,
    query_result: Option<Result<QueryResult, String>>,
    report_job: String,
    report_spec: String,
    report_specs: Vec<String>,
    report_rx: Option<Receiver<Result<String, String>>>,
    report_result: Option<Result<String, String>>,
    report_open_error: Option<String>,
}

impl NosyJackdawApp {
    fn new(scripted: bool) -> Self {
        let mut paths = AppPaths::load_default();
        if scripted {
            paths = paths.with_env_overrides();
        }
        let settings_draft = paths.clone();
        let mut app = Self {
            paths,
            settings_draft,
            settings_status: None,
            scripted,
            scene: scene::Scene::default(),
            tab: Tab::Jobs,
            jobs: Vec::new(),
            jobs_last_refresh: None,
            jobs_status: None,
            selected_job: None,
            job_detail_rx: None,
            job_detail: None,
            log_job: String::new(),
            log_text: String::new(),
            log_error: None,
            log_last_refresh: None,
            frames_job: String::new(),
            frames_rx: None,
            frames_result: None,
            classify_job: String::new(),
            classify_rules: String::new(),
            classify_st_files: Vec::new(),
            classify_rx: None,
            classify_counts_rx: None,
            classify_counts: Vec::new(),
            classify_status: None,
            hc_n: 25,
            hc_seed: 2026,
            hc_out: "handcheck.csv".to_string(),
            hc_exclude_csvs: Vec::new(),
            hc_exclude_lists: Vec::new(),
            hc_full_classes: String::new(),
            hc_draw_rx: None,
            hc_draw_status: None,
            hc_checks: Vec::new(),
            hc_pass: 22,
            hc_of: 25,
            hc_score_rx: None,
            hc_score_result: None,
            hc_apply_rx: None,
            hc_apply_status: None,
            query_sql: "SELECT * FROM dns LIMIT 20".to_string(),
            query_datasets: Vec::new(),
            query_max_rows: 100,
            query_rx: None,
            query_result: None,
            report_job: String::new(),
            report_spec: String::new(),
            report_specs: Vec::new(),
            report_rx: None,
            report_result: None,
            report_open_error: None,
        };
        app.refresh_jobs();
        app.refresh_specs();
        app
    }

    fn refresh_jobs(&mut self) {
        self.jobs = load_rows(&self.paths);
        self.jobs_last_refresh = Some(Instant::now());
        if let Some(first) = self.jobs.first() {
            if self.log_job.is_empty() {
                self.log_job = first.id.clone();
            }
            if self.frames_job.is_empty() {
                self.frames_job = first.id.clone();
            }
            if self.classify_job.is_empty() {
                self.classify_job = first.id.clone();
            }
            if self.report_job.is_empty() {
                self.report_job = first.id.clone();
            }
        }
        if let Some(job_id) = self.selected_job.clone() {
            if self.job_detail_rx.is_none() {
                self.spawn_job_detail(&job_id, None);
            }
        }
    }

    fn select_job(&mut self, job_id: &str, ctx: &egui::Context) {
        self.selected_job = Some(job_id.to_string());
        self.job_detail = None;
        self.spawn_job_detail(job_id, Some(ctx));
    }

    fn spawn_job_detail(&mut self, job_id: &str, ctx: Option<&egui::Context>) {
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let id = job_id.to_string();
        let ctx_clone = ctx.cloned();
        self.job_detail_rx = Some(rx);
        thread::spawn(move || {
            let res = load_job_detail(&paths, &id);
            let _ = tx.send(res);
            if let Some(c) = ctx_clone {
                c.request_repaint();
            }
        });
    }

    fn load_frames(&mut self, ctx: &egui::Context) {
        if self.frames_job.is_empty() || self.frames_rx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.frames_job.clone();
        let ctx_clone = ctx.clone();
        self.frames_rx = Some(rx);
        thread::spawn(move || {
            let res = load_frame_overview(&paths, &job);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn load_classify_counts(&mut self, ctx: &egui::Context) {
        if self.classify_job.is_empty() || self.classify_counts_rx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.classify_job.clone();
        let ctx_clone = ctx.clone();
        self.classify_counts_rx = Some(rx);
        thread::spawn(move || {
            let res = load_classify_counts(&paths, &job);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn start_classify(&mut self, ctx: &egui::Context) {
        if self.classify_job.is_empty()
            || self.classify_rules.trim().is_empty()
            || self.classify_rx.is_some()
        {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.classify_job.clone();
        let rules = PathBuf::from(self.classify_rules.trim());
        let st_files = self.classify_st_files.clone();
        let ctx_clone = ctx.clone();
        self.classify_rx = Some(rx);
        self.classify_status = None;
        thread::spawn(move || {
            let res = run_classify_job(&paths, &job, &rules, &st_files);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn start_draw(&mut self, ctx: &egui::Context) {
        if self.classify_job.is_empty()
            || self.hc_out.trim().is_empty()
            || self.hc_draw_rx.is_some()
        {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.classify_job.clone();
        let n = self.hc_n;
        let seed = self.hc_seed;
        let ex_csvs = self.hc_exclude_csvs.clone();
        let ex_lists = self.hc_exclude_lists.clone();
        let full = self.hc_full_classes.clone();
        let out = PathBuf::from(self.hc_out.trim());
        let ctx_clone = ctx.clone();
        self.hc_draw_rx = Some(rx);
        self.hc_draw_status = None;
        thread::spawn(move || {
            let res = run_handcheck_draw(&paths, &job, n, seed, &ex_csvs, &ex_lists, &full, &out);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn start_score(&mut self, ctx: &egui::Context) {
        if self.classify_job.is_empty() || self.hc_checks.is_empty() || self.hc_score_rx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.classify_job.clone();
        let checks = self.hc_checks.clone();
        let pass = self.hc_pass;
        let of = self.hc_of;
        let ctx_clone = ctx.clone();
        self.hc_score_rx = Some(rx);
        thread::spawn(move || {
            let res = run_handcheck_score(&paths, &job, &checks, pass, of);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn start_apply(&mut self, ctx: &egui::Context) {
        if self.classify_job.is_empty() || self.hc_checks.is_empty() || self.hc_apply_rx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.classify_job.clone();
        let verdicts = self.hc_checks.clone();
        let ctx_clone = ctx.clone();
        self.hc_apply_rx = Some(rx);
        self.hc_apply_status = None;
        thread::spawn(move || {
            let res = run_handcheck_apply(&paths, &job, &verdicts);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn start_query(&mut self, ctx: &egui::Context) {
        if self.query_rx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let sql = self.query_sql.clone();
        let datasets = self.query_datasets.clone();
        let max_rows = self.query_max_rows;
        let ctx_clone = ctx.clone();
        self.query_rx = Some(rx);
        thread::spawn(move || {
            let res = run_query(&paths, &sql, &datasets, max_rows);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn start_report(&mut self, ctx: &egui::Context) {
        if self.report_rx.is_some() || self.report_job.is_empty() || self.report_spec.is_empty() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let paths = self.paths.clone();
        let job = self.report_job.clone();
        let spec = self.report_spec.clone();
        let ctx_clone = ctx.clone();
        self.report_rx = Some(rx);
        self.report_open_error = None;
        thread::spawn(move || {
            let res = build_report(&paths, &job, &spec);
            let _ = tx.send(res);
            ctx_clone.request_repaint();
        });
    }

    fn has_active_worker(&self) -> bool {
        self.job_detail_rx.is_some()
            || self.frames_rx.is_some()
            || self.classify_rx.is_some()
            || self.classify_counts_rx.is_some()
            || self.hc_draw_rx.is_some()
            || self.hc_score_rx.is_some()
            || self.hc_apply_rx.is_some()
            || self.query_rx.is_some()
            || self.report_rx.is_some()
    }

    fn refresh_specs(&mut self) {
        self.report_specs = list_report_specs(&self.paths);
        if self.report_spec.is_empty() {
            if let Some(first) = self.report_specs.first() {
                self.report_spec = first.clone();
            }
        }
    }

    fn refresh_log(&mut self) {
        self.log_last_refresh = Some(Instant::now());
        if self.log_job.is_empty() {
            self.log_text.clear();
            self.log_error = None;
            return;
        }
        match tail(&self.paths, &self.log_job, LOG_LINES) {
            Ok(text) => {
                self.log_text = text;
                self.log_error = None;
            }
            Err(err) => {
                self.log_error = Some(err);
            }
        }
    }

    fn poll_workers(&mut self, ctx: &egui::Context) {
        poll_slot(&mut self.job_detail_rx, ctx, "job detail", |res| {
            self.job_detail = Some(res);
        });
        poll_slot(&mut self.frames_rx, ctx, "frames", |res| {
            self.frames_result = Some(res);
        });
        poll_slot(
            &mut self.classify_counts_rx,
            ctx,
            "classify counts",
            |res| match res {
                Ok(counts) => self.classify_counts = counts,
                Err(err) => self.classify_status = Some(Err(err)),
            },
        );
        poll_slot(&mut self.classify_rx, ctx, "classify", |res| match res {
            Ok((rows, parts, counts)) => {
                self.classify_counts = counts;
                self.classify_status = Some(Ok(format!("Classified {rows} rows ({parts} parts)")));
            }
            Err(err) => self.classify_status = Some(Err(err)),
        });
        poll_slot(
            &mut self.hc_draw_rx,
            ctx,
            "handcheck draw",
            |res| match res {
                Ok(rows) => {
                    self.hc_draw_status =
                        Some(Ok(format!("Drew {rows} rows into {}", self.hc_out)));
                }
                Err(err) => self.hc_draw_status = Some(Err(err)),
            },
        );
        poll_slot(&mut self.hc_score_rx, ctx, "handcheck score", |res| {
            self.hc_score_result = Some(res);
        });
        poll_slot(
            &mut self.hc_apply_rx,
            ctx,
            "handcheck apply",
            |res| match res {
                Ok((kept, dropped)) => {
                    self.hc_apply_status = Some(Ok(format!(
                        "Confirmed {kept} rows, dropped {dropped} as wrong"
                    )));
                }
                Err(err) => self.hc_apply_status = Some(Err(err)),
            },
        );
        poll_slot(&mut self.query_rx, ctx, "query", |res| {
            self.query_result = Some(res);
        });
        poll_slot(&mut self.report_rx, ctx, "report", |res| {
            self.report_result = Some(res);
        });
    }

    fn render_tabs(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        ui.horizontal(|ui| {
            let tabs = [
                (Tab::Jobs, "Jobs"),
                (Tab::Log, "Log"),
                (Tab::Frames, "Frames"),
                (Tab::Classify, "Classify"),
                (Tab::Query, "Query"),
                (Tab::Report, "Report"),
                (Tab::Settings, "Settings"),
            ];
            for (tab, label) in tabs {
                if ui.selectable_label(self.tab == tab, label).clicked() {
                    self.switch_tab(tab, ctx);
                }
            }
        });
    }

    fn switch_tab(&mut self, tab: Tab, ctx: &egui::Context) {
        self.tab = tab;
        match tab {
            Tab::Jobs => self.refresh_jobs(),
            Tab::Log => self.refresh_log(),
            Tab::Frames => {
                if self.frames_result.is_none() && !self.frames_job.is_empty() {
                    self.load_frames(ctx);
                }
            }
            Tab::Classify => {
                if self.classify_counts.is_empty() && !self.classify_job.is_empty() {
                    self.load_classify_counts(ctx);
                }
            }
            Tab::Report => self.refresh_specs(),
            Tab::Query | Tab::Settings => {}
        }
    }

    fn render_jobs_tab(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        if self
            .jobs_last_refresh
            .is_none_or(|t| t.elapsed() >= REFRESH_INTERVAL)
        {
            self.refresh_jobs();
        }
        ctx.request_repaint_after(REFRESH_INTERVAL);

        ui.horizontal(|ui| {
            if ui.button("Refresh").clicked() {
                self.refresh_jobs();
            }
            ui.label(format!("{} job(s)", self.jobs.len()));
            if let Some(status) = &self.jobs_status {
                show_status_message(ui, status);
            }
        });
        ui.separator();

        if self.jobs.is_empty() {
            ui.label("No job files found in jobs directory.");
            return;
        }

        let mut pending_action: Option<Result<String, String>> = None;
        let mut clicked_job: Option<String> = None;
        let paths = self.paths.clone();
        let rows = self.jobs.clone();
        let selected_id = self.selected_job.clone();
        let grid_max_h = if selected_id.is_some() {
            (ui.available_height() * 0.45).max(160.0)
        } else {
            ui.available_height()
        };

        ScrollArea::both()
            .id_salt("jobs_grid_scroll")
            .max_height(grid_max_h)
            .show(ui, |ui| {
                egui::Grid::new("jobs_grid")
                    .striped(true)
                    .spacing([12.0, 6.0])
                    .show(ui, |ui| {
                        for heading in [
                            "ID",
                            "Question",
                            "Class",
                            "Schedule",
                            "Status",
                            "Last result",
                            "Actions",
                        ] {
                            ui.strong(heading);
                        }
                        ui.end_row();

                        for row in &rows {
                            let is_sel = selected_id.as_deref() == Some(row.id.as_str());
                            if ui
                                .selectable_label(is_sel, RichText::new(&row.id).monospace())
                                .clicked()
                            {
                                clicked_job = Some(row.id.clone());
                            }
                            ui.label(&row.question);
                            ui.label(if row.resource_class.is_empty() {
                                "-"
                            } else {
                                &row.resource_class
                            });
                            ui.label(if row.schedule.is_empty() {
                                "-"
                            } else {
                                &row.schedule
                            });

                            ui.horizontal(|ui| {
                                let valid_chip = if row.valid {
                                    ui.colored_label(Color32::from_rgb(34, 139, 34), "valid")
                                } else {
                                    ui.colored_label(Color32::RED, "invalid")
                                };
                                if !row.messages.is_empty() {
                                    valid_chip.on_hover_text(row.messages.join("\n"));
                                }
                                if let Some(run) = &row.running {
                                    if run.paused {
                                        ui.colored_label(Color32::from_rgb(200, 140, 0), "paused");
                                    } else {
                                        ui.colored_label(
                                            Color32::from_rgb(30, 120, 210),
                                            "running",
                                        );
                                    }
                                }
                                if let Some(waiting) = &row.waiting {
                                    let chip = ui.colored_label(
                                        Color32::from_rgb(220, 45, 20),
                                        RichText::new("WAITING ON A HUMAN").strong(),
                                    );
                                    let hover = match &row.gate {
                                        Some(g) => format!(
                                            "Gate file: {} (stage '{}' waits)",
                                            g.file, g.before
                                        ),
                                        None => waiting.clone(),
                                    };
                                    chip.on_hover_text(hover);
                                }
                            });

                            let last_text = match row.last_ok {
                                Some(true) => "ok",
                                Some(false) => "failed",
                                None => "-",
                            };
                            let last_resp = ui.label(last_text);
                            if let Some(ts) = row.last_finished {
                                last_resp.on_hover_text(format!(
                                    "Finished {}",
                                    crate::wave::utc_datetime(ts)
                                ));
                            }

                            ui.horizontal(|ui| {
                                let can_start = row.valid && row.running.is_none();
                                let can_pause = row.running.as_ref().is_some_and(|r| !r.paused);
                                let can_resume = row.running.as_ref().is_some_and(|r| r.paused);
                                let can_stop = row.running.is_some();

                                if ui
                                    .add_enabled(can_start, egui::Button::new("Start"))
                                    .clicked()
                                {
                                    pending_action = Some(start(&paths, &row.id));
                                }
                                if ui
                                    .add_enabled(can_pause, egui::Button::new("Pause"))
                                    .clicked()
                                {
                                    pending_action = Some(pause(&paths, &row.id));
                                }
                                if ui
                                    .add_enabled(can_resume, egui::Button::new("Resume"))
                                    .clicked()
                                {
                                    pending_action = Some(resume(&paths, &row.id));
                                }
                                if ui
                                    .add_enabled(can_stop, egui::Button::new("Stop"))
                                    .clicked()
                                {
                                    pending_action = Some(stop(&paths, &row.id));
                                }
                            });
                            ui.end_row();
                        }
                    });
            });

        if let Some(id) = clicked_job {
            self.select_job(&id, ctx);
        }

        if let Some(sel) = &self.selected_job {
            ui.separator();
            ui.horizontal(|ui| {
                ui.strong(format!("Job: {sel}"));
                if self.job_detail_rx.is_some() {
                    ui.spinner();
                }
            });
            match &self.job_detail {
                Some(Ok(detail)) => {
                    ui.horizontal(|ui| {
                        if let Some(wave) = &detail.latest_wave {
                            ui.label(format!("Latest wave: {wave}"));
                        }
                        if let Some(gate) = &detail.gate {
                            let state = if gate.present { "present" } else { "missing" };
                            ui.label(format!(
                                "Gate: {} ({state}, before {})",
                                gate.file, gate.before
                            ));
                        }
                    });
                    ScrollArea::vertical()
                        .id_salt("job_detail_scroll")
                        .show(ui, |ui| {
                            egui::Grid::new("job_detail_stages")
                                .striped(true)
                                .spacing([12.0, 4.0])
                                .show(ui, |ui| {
                                    for h in ["Stage", "Dataset path", "Rows", "Parts", "State"] {
                                        ui.strong(h);
                                    }
                                    ui.end_row();
                                    for s in &detail.stages {
                                        ui.label(&s.stage);
                                        ui.monospace(s.path.to_string_lossy().as_ref());
                                        ui.label(
                                            s.rows
                                                .map_or_else(|| "-".to_string(), |r| r.to_string()),
                                        );
                                        ui.label(
                                            s.parts
                                                .map_or_else(|| "-".to_string(), |p| p.to_string()),
                                        );
                                        let state_str = match s.progress {
                                            StageProgress::Done => "done",
                                            StageProgress::InProgress => "in progress",
                                            StageProgress::Missing => "missing",
                                        };
                                        ui.label(state_str);
                                        ui.end_row();
                                    }
                                });
                            ui.add_space(6.0);
                            ui.strong("Recent log:");
                            let mut log_str = if detail.log_tail.is_empty() {
                                "(no log lines)"
                            } else {
                                detail.log_tail.as_str()
                            };
                            ui.add(
                                TextEdit::multiline(&mut log_str)
                                    .font(egui::TextStyle::Monospace)
                                    .desired_rows(6)
                                    .desired_width(f32::INFINITY),
                            );
                        });
                }
                Some(Err(err)) => {
                    ui.colored_label(Color32::RED, err);
                }
                None => {}
            }
        }

        if let Some(res) = pending_action {
            self.jobs_status = Some(res);
            self.refresh_jobs();
        }
    }

    fn render_log_tab(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        if self
            .log_last_refresh
            .is_none_or(|t| t.elapsed() >= REFRESH_INTERVAL)
        {
            self.refresh_log();
        }
        ctx.request_repaint_after(REFRESH_INTERVAL);

        let prev_job = self.log_job.clone();
        ui.horizontal(|ui| {
            ui.label("Job:");
            egui::ComboBox::from_id_salt("log_job_picker")
                .selected_text(if self.log_job.is_empty() {
                    "(select job)"
                } else {
                    &self.log_job
                })
                .show_ui(ui, |ui| {
                    for row in &self.jobs {
                        ui.selectable_value(&mut self.log_job, row.id.clone(), &row.id);
                    }
                });

            if ui.button("Refresh").clicked() || self.log_job != prev_job {
                self.refresh_log();
            }
        });
        ui.separator();

        if let Some(err) = &self.log_error {
            ui.colored_label(Color32::RED, err);
        }

        ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let mut text = if self.log_text.is_empty() {
                    "(no log lines)"
                } else {
                    self.log_text.as_str()
                };
                ui.add(
                    TextEdit::multiline(&mut text)
                        .font(egui::TextStyle::Monospace)
                        .desired_width(f32::INFINITY),
                );
            });
    }

    fn render_frames_tab(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let prev_job = self.frames_job.clone();
        ui.horizontal(|ui| {
            ui.label("Job:");
            egui::ComboBox::from_id_salt("frames_job_picker")
                .selected_text(if self.frames_job.is_empty() {
                    "(select job)"
                } else {
                    &self.frames_job
                })
                .show_ui(ui, |ui| {
                    for row in &self.jobs {
                        ui.selectable_value(&mut self.frames_job, row.id.clone(), &row.id);
                    }
                });
            let running = self.frames_rx.is_some();
            if (ui
                .add_enabled(!running, egui::Button::new("Load"))
                .clicked()
                || self.frames_job != prev_job)
                && !self.frames_job.is_empty()
            {
                self.load_frames(ctx);
            }
            if running {
                ui.spinner();
            }
        });
        ui.separator();

        match &self.frames_result {
            Some(Ok(overview)) => {
                let state = if overview.done { "done" } else { "in progress" };
                ui.label(format!("Rows: {}   State: {state}", overview.total_rows));
                ui.add_space(6.0);
                ui.columns(2, |cols| {
                    cols[0].strong("First 200 rows");
                    ScrollArea::both()
                        .id_salt("frames_rows_scroll")
                        .show(&mut cols[0], |ui| {
                            egui::Grid::new("frames_rows_grid")
                                .striped(true)
                                .spacing([10.0, 4.0])
                                .show(ui, |ui| {
                                    ui.strong("Host");
                                    ui.strong("Label");
                                    ui.end_row();
                                    for (host, label) in &overview.sample_rows {
                                        ui.monospace(host);
                                        ui.label(if label.is_empty() { "-" } else { label });
                                        ui.end_row();
                                    }
                                });
                        });

                    cols[1].strong("Top 50 labels");
                    if overview.more_labels {
                        cols[1].label("and more (> 10,000 distinct labels)");
                    }
                    ScrollArea::both()
                        .id_salt("frames_labels_scroll")
                        .show(&mut cols[1], |ui| {
                            egui::Grid::new("frames_labels_grid")
                                .striped(true)
                                .spacing([10.0, 4.0])
                                .show(ui, |ui| {
                                    ui.strong("Label");
                                    ui.strong("Count");
                                    ui.end_row();
                                    for (label, count) in &overview.label_counts {
                                        ui.label(label);
                                        ui.monospace(count.to_string());
                                        ui.end_row();
                                    }
                                });
                        });
                });
            }
            Some(Err(err)) => {
                ui.colored_label(Color32::RED, err);
            }
            None => {
                if self.frames_rx.is_none() {
                    ui.label("Select a job to inspect its frame dataset.");
                }
            }
        }
    }

    fn render_classify_tab(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let prev_job = self.classify_job.clone();
        ui.horizontal(|ui| {
            ui.label("Job:");
            egui::ComboBox::from_id_salt("classify_job_picker")
                .selected_text(if self.classify_job.is_empty() {
                    "(select job)"
                } else {
                    &self.classify_job
                })
                .show_ui(ui, |ui| {
                    for row in &self.jobs {
                        ui.selectable_value(&mut self.classify_job, row.id.clone(), &row.id);
                    }
                });
            if self.classify_job != prev_job && !self.classify_job.is_empty() {
                self.load_classify_counts(ctx);
            }
        });
        ui.separator();

        ScrollArea::vertical()
            .id_salt("classify_tab_scroll")
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label("Rules file:");
                    ui.add(TextEdit::singleline(&mut self.classify_rules).desired_width(380.0));
                    if ui.button("Browse").clicked() {
                        if let Some(chosen) = rfd::FileDialog::new()
                            .add_filter("TOML", &["toml"])
                            .pick_file()
                        {
                            self.classify_rules = chosen.to_string_lossy().into_owned();
                        }
                    }
                    let running = self.classify_rx.is_some();
                    let can_run = !running
                        && !self.classify_job.is_empty()
                        && !self.classify_rules.trim().is_empty();
                    if ui
                        .add_enabled(can_run, egui::Button::new("Run classify"))
                        .clicked()
                    {
                        self.start_classify(ctx);
                    }
                    if running {
                        ui.spinner();
                    }
                });

                if let Some(status) = &self.classify_status {
                    show_status_message(ui, status);
                }

                file_list_editor(
                    ui,
                    "ShoutingToad crawl files:",
                    "st_crawl_files",
                    &mut self.classify_st_files,
                    &["shoutingtoad", "ndjson", "gz"],
                );

                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.strong("Confirmed classes");
                    if self.classify_counts_rx.is_some() {
                        ui.spinner();
                    }
                });
                if self.classify_counts.is_empty() {
                    ui.label("(no classified rows)");
                } else {
                    egui::Grid::new("classify_counts_grid")
                        .striped(true)
                        .spacing([12.0, 4.0])
                        .show(ui, |ui| {
                            ui.strong("Class");
                            ui.strong("Confirmed");
                            ui.end_row();
                            for (class, count) in &self.classify_counts {
                                ui.label(class);
                                ui.monospace(count.to_string());
                                ui.end_row();
                            }
                        });
                }

                ui.add_space(10.0);
                ui.separator();
                ui.strong("Hand checks");

                ui.add_space(4.0);
                ui.strong("Draw");
                ui.horizontal(|ui| {
                    ui.label("n:");
                    ui.add(egui::DragValue::new(&mut self.hc_n).range(1..=1000));
                    ui.label("seed:");
                    ui.add(egui::DragValue::new(&mut self.hc_seed));
                    ui.label("Output CSV:");
                    ui.add(TextEdit::singleline(&mut self.hc_out).desired_width(240.0));
                    if ui.button("Browse").clicked() {
                        if let Some(chosen) = rfd::FileDialog::new()
                            .set_file_name("handcheck.csv")
                            .save_file()
                        {
                            self.hc_out = chosen.to_string_lossy().into_owned();
                        }
                    }
                });
                ui.horizontal(|ui| {
                    ui.label("Full check classes (comma-separated):");
                    ui.add(TextEdit::singleline(&mut self.hc_full_classes).desired_width(260.0));
                });
                file_list_editor(
                    ui,
                    "Exclude CSVs:",
                    "hc_exclude_csvs",
                    &mut self.hc_exclude_csvs,
                    &["csv"],
                );
                file_list_editor(
                    ui,
                    "Exclude text lists:",
                    "hc_exclude_lists",
                    &mut self.hc_exclude_lists,
                    &["txt"],
                );
                ui.horizontal(|ui| {
                    let drawing = self.hc_draw_rx.is_some();
                    let can_draw =
                        !drawing && !self.classify_job.is_empty() && !self.hc_out.trim().is_empty();
                    if ui
                        .add_enabled(can_draw, egui::Button::new("Draw"))
                        .clicked()
                    {
                        self.start_draw(ctx);
                    }
                    if drawing {
                        ui.spinner();
                    }
                    if let Some(status) = &self.hc_draw_status {
                        show_status_message(ui, status);
                    }
                });

                ui.add_space(8.0);
                ui.strong("Score & Apply verdicts");
                file_list_editor(
                    ui,
                    "Judged CSVs:",
                    "hc_checks",
                    &mut self.hc_checks,
                    &["csv"],
                );
                ui.horizontal(|ui| {
                    ui.label("Pass:");
                    ui.add(egui::DragValue::new(&mut self.hc_pass).range(1..=1000));
                    ui.label("of:");
                    ui.add(egui::DragValue::new(&mut self.hc_of).range(1..=1000));

                    let scoring = self.hc_score_rx.is_some();
                    let can_score =
                        !scoring && !self.classify_job.is_empty() && !self.hc_checks.is_empty();
                    if ui
                        .add_enabled(can_score, egui::Button::new("Score"))
                        .clicked()
                    {
                        self.start_score(ctx);
                    }
                    if scoring {
                        ui.spinner();
                    }

                    let applying = self.hc_apply_rx.is_some();
                    let can_apply =
                        !applying && !self.classify_job.is_empty() && !self.hc_checks.is_empty();
                    if ui
                        .add_enabled(can_apply, egui::Button::new("Apply verdicts"))
                        .clicked()
                    {
                        self.start_apply(ctx);
                    }
                    if applying {
                        ui.spinner();
                    }
                });

                if let Some(status) = &self.hc_apply_status {
                    show_status_message(ui, status);
                }

                match &self.hc_score_result {
                    Some(Ok(report)) => {
                        if let Some(gate_path) = &report.gate_written {
                            ui.colored_label(
                                Color32::from_rgb(34, 139, 34),
                                format!("Gate file written: {}", gate_path.display()),
                            );
                        } else if report.gate_configured {
                            ui.label("Gate file not written (not all classes passed).");
                        }
                        egui::Grid::new("hc_score_grid")
                            .striped(true)
                            .spacing([12.0, 4.0])
                            .show(ui, |ui| {
                                for h in ["Class", "Drawn", "Judged", "Correct", "Needed", "Result"]
                                {
                                    ui.strong(h);
                                }
                                ui.end_row();
                                for s in &report.scores {
                                    ui.label(&s.class);
                                    ui.monospace(s.drawn.to_string());
                                    ui.monospace(s.judged.to_string());
                                    ui.monospace(s.correct.to_string());
                                    ui.monospace(s.needed.to_string());
                                    if s.passed() {
                                        ui.colored_label(Color32::from_rgb(34, 139, 34), "pass");
                                    } else {
                                        ui.colored_label(Color32::RED, "fail");
                                    }
                                    ui.end_row();
                                }
                            });
                    }
                    Some(Err(err)) => {
                        ui.colored_label(Color32::RED, err);
                    }
                    None => {}
                }
            });
    }

    fn render_query_tab(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        ui.label("Datasets:");
        let mut remove_idx: Option<usize> = None;
        for (idx, ds) in self.query_datasets.iter_mut().enumerate() {
            ui.horizontal(|ui| {
                ui.label("View:");
                ui.add(TextEdit::singleline(&mut ds.name).desired_width(100.0));
                ui.label("Job:");
                egui::ComboBox::from_id_salt(("query_job", idx))
                    .selected_text(if ds.job.is_empty() {
                        "(select)"
                    } else {
                        &ds.job
                    })
                    .show_ui(ui, |ui| {
                        for row in &self.jobs {
                            ui.selectable_value(&mut ds.job, row.id.clone(), &row.id);
                        }
                    });
                ui.label("Stage:");
                let stages = available_query_stages(&self.paths, &ds.job, &ds.stage);
                egui::ComboBox::from_id_salt(("query_stage", idx))
                    .selected_text(&ds.stage)
                    .show_ui(ui, |ui| {
                        for stage in &stages {
                            ui.selectable_value(&mut ds.stage, stage.clone(), stage);
                        }
                    });
                if ui.button("Remove").clicked() {
                    remove_idx = Some(idx);
                }
            });
        }
        if let Some(idx) = remove_idx {
            self.query_datasets.remove(idx);
        }

        ui.horizontal(|ui| {
            if ui.button("Add dataset").clicked() {
                let default_job = self.jobs.first().map(|j| j.id.clone()).unwrap_or_default();
                let default_name = if self.query_datasets.is_empty() {
                    "dns".to_string()
                } else {
                    format!("ds_{}", self.query_datasets.len() + 1)
                };
                self.query_datasets.push(DatasetBinding {
                    name: default_name,
                    job: default_job,
                    stage: "dns".to_string(),
                });
            }
            ui.label("Max rows:");
            ui.add(egui::DragValue::new(&mut self.query_max_rows).range(1..=1000));

            let running = self.query_rx.is_some();
            if ui.add_enabled(!running, egui::Button::new("Run")).clicked() {
                let (tx, rx) = mpsc::channel();
                let paths = self.paths.clone();
                let sql = self.query_sql.clone();
                let datasets = self.query_datasets.clone();
                let max_rows = self.query_max_rows;
                let ctx_clone = ctx.clone();
                self.query_rx = Some(rx);
                thread::spawn(move || {
                    let res = run_query(&paths, &sql, &datasets, max_rows);
                    let _ = tx.send(res);
                    ctx_clone.request_repaint();
                });
            }
            if running {
                ui.label("running...");
            }
        });

        ui.add(
            TextEdit::multiline(&mut self.query_sql)
                .code_editor()
                .desired_rows(5)
                .desired_width(f32::INFINITY),
        );
        ui.separator();

        match &self.query_result {
            Some(Ok(table)) => {
                let note = if table.truncated {
                    format!("{} row(s) (truncated)", table.rows.len())
                } else {
                    format!("{} row(s)", table.rows.len())
                };
                ui.label(note);
                ScrollArea::both().show(ui, |ui| {
                    egui::Grid::new("query_results_grid")
                        .striped(true)
                        .spacing([10.0, 4.0])
                        .show(ui, |ui| {
                            for col in &table.columns {
                                ui.strong(col);
                            }
                            ui.end_row();
                            for row in &table.rows {
                                for cell in row {
                                    ui.monospace(format_cell(cell));
                                }
                                ui.end_row();
                            }
                        });
                });
            }
            Some(Err(err)) => {
                ui.colored_label(Color32::RED, err);
            }
            None => {}
        }
    }

    fn render_report_tab(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        ui.horizontal(|ui| {
            ui.label("Job:");
            egui::ComboBox::from_id_salt("report_job_picker")
                .selected_text(if self.report_job.is_empty() {
                    "(select job)"
                } else {
                    &self.report_job
                })
                .show_ui(ui, |ui| {
                    for row in &self.jobs {
                        ui.selectable_value(&mut self.report_job, row.id.clone(), &row.id);
                    }
                });

            ui.label("Spec:");
            egui::ComboBox::from_id_salt("report_spec_picker")
                .selected_text(if self.report_spec.is_empty() {
                    "(select spec)"
                } else {
                    &self.report_spec
                })
                .show_ui(ui, |ui| {
                    for spec in &self.report_specs {
                        ui.selectable_value(&mut self.report_spec, spec.clone(), spec);
                    }
                });

            if ui.button("Refresh specs").clicked() {
                self.refresh_specs();
            }

            let running = self.report_rx.is_some();
            let can_build = !running && !self.report_job.is_empty() && !self.report_spec.is_empty();
            if ui
                .add_enabled(can_build, egui::Button::new("Build"))
                .clicked()
            {
                let (tx, rx) = mpsc::channel();
                let paths = self.paths.clone();
                let job = self.report_job.clone();
                let spec = self.report_spec.clone();
                let ctx_clone = ctx.clone();
                self.report_rx = Some(rx);
                self.report_open_error = None;
                thread::spawn(move || {
                    let res = build_report(&paths, &job, &spec);
                    let _ = tx.send(res);
                    ctx_clone.request_repaint();
                });
            }

            let out_dir = report_dir(&self.paths, &self.report_job).ok();
            let can_open = out_dir.as_ref().is_some_and(|d| d.is_dir());
            if ui
                .add_enabled(can_open, egui::Button::new("Open report folder"))
                .clicked()
            {
                if let Some(dir) = out_dir {
                    self.report_open_error = open_folder(&dir).err();
                }
            }

            if running {
                ui.label("running...");
            }
        });
        ui.separator();

        if let Some(err) = &self.report_open_error {
            ui.colored_label(Color32::RED, err);
        }

        match &self.report_result {
            Some(Ok(summary)) => {
                ScrollArea::both()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        let mut text = summary.as_str();
                        ui.add(
                            TextEdit::multiline(&mut text)
                                .font(egui::TextStyle::Monospace)
                                .desired_width(f32::INFINITY),
                        );
                    });
            }
            Some(Err(err)) => {
                ui.colored_label(Color32::RED, err);
            }
            None => {}
        }
    }

    fn render_settings_tab(&mut self, ui: &mut egui::Ui) {
        egui::Grid::new("settings_grid")
            .num_columns(3)
            .spacing([10.0, 8.0])
            .show(ui, |ui| {
                folder_row(ui, "Jobs dir:", &mut self.settings_draft.jobs_dir);
                folder_row(ui, "State dir:", &mut self.settings_draft.state_dir);
                folder_row(ui, "Data dir:", &mut self.settings_draft.data_dir);
                folder_row(ui, "Templates dir:", &mut self.settings_draft.templates_dir);
                folder_row(ui, "Reports dir:", &mut self.settings_draft.reports_dir);
            });

        ui.add_space(8.0);
        ui.horizontal(|ui| {
            if ui.button("Save").clicked() {
                if self.scripted {
                    self.paths = self.settings_draft.clone();
                    self.settings_status =
                        Some(Ok("Settings updated in memory (scripted mode).".to_string()));
                    self.refresh_jobs();
                    self.refresh_specs();
                } else {
                    match self.settings_draft.save_default() {
                        Ok(()) => {
                            self.paths = self.settings_draft.clone();
                            self.settings_status = Some(Ok("Settings saved.".to_string()));
                            self.refresh_jobs();
                            self.refresh_specs();
                        }
                        Err(err) => {
                            self.settings_status = Some(Err(err));
                        }
                    }
                }
            }
            if let Some(status) = &self.settings_status {
                show_status_message(ui, status);
            }
        });
    }
}

impl eframe::App for NosyJackdawApp {
    fn raw_input_hook(&mut self, _ctx: &egui::Context, raw: &mut egui::RawInput) {
        raw.events.append(&mut self.scene.events);
    }

    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_workers(ctx);
        if self.scripted {
            self.scene_tick(ctx);
        }

        egui::TopBottomPanel::top("top_tabs").show(ctx, |ui| {
            self.render_tabs(ui, ctx);
        });

        egui::CentralPanel::default().show(ctx, |ui| match self.tab {
            Tab::Jobs => self.render_jobs_tab(ui, ctx),
            Tab::Log => self.render_log_tab(ui, ctx),
            Tab::Frames => self.render_frames_tab(ui, ctx),
            Tab::Classify => self.render_classify_tab(ui, ctx),
            Tab::Query => self.render_query_tab(ui, ctx),
            Tab::Report => self.render_report_tab(ui, ctx),
            Tab::Settings => self.render_settings_tab(ui),
        });
    }
}

fn poll_slot<T>(
    slot: &mut Option<Receiver<Result<T, String>>>,
    ctx: &egui::Context,
    name: &str,
    on_done: impl FnOnce(Result<T, String>),
) {
    let Some(rx) = slot else {
        return;
    };
    match rx.try_recv() {
        Ok(res) => {
            *slot = None;
            on_done(res);
        }
        Err(TryRecvError::Empty) => {
            ctx.request_repaint_after(Duration::from_millis(100));
        }
        Err(TryRecvError::Disconnected) => {
            *slot = None;
            on_done(Err(format!("{name} worker stopped unexpectedly")));
        }
    }
}

fn file_list_editor(
    ui: &mut egui::Ui,
    label: &str,
    id_salt: &str,
    files: &mut Vec<PathBuf>,
    extensions: &[&str],
) {
    ui.horizontal(|ui| {
        ui.label(label);
        if ui.button("Add").clicked() {
            let mut dialog = rfd::FileDialog::new();
            if !extensions.is_empty() {
                dialog = dialog.add_filter("Files", extensions);
            }
            if let Some(chosen) = dialog.pick_files() {
                files.extend(chosen);
            }
        }
    });
    let mut remove_idx = None;
    ui.push_id(id_salt, |ui| {
        for (idx, path) in files.iter().enumerate() {
            ui.horizontal(|ui| {
                ui.monospace(path.to_string_lossy().as_ref());
                if ui.button("Remove").clicked() {
                    remove_idx = Some(idx);
                }
            });
        }
    });
    if let Some(idx) = remove_idx {
        files.remove(idx);
    }
}

fn folder_row(ui: &mut egui::Ui, label: &str, path: &mut PathBuf) {
    ui.label(label);
    let mut text = path.to_string_lossy().into_owned();
    let changed = ui
        .add_sized([420.0, 20.0], TextEdit::singleline(&mut text))
        .changed();
    if changed {
        *path = PathBuf::from(text);
    }
    if ui.button("Browse").clicked() {
        let mut dialog = rfd::FileDialog::new();
        if path.is_dir() {
            dialog = dialog.set_directory(&*path);
        }
        if let Some(chosen) = dialog.pick_folder() {
            *path = chosen;
        }
    }
    ui.end_row();
}

fn show_status_message(ui: &mut egui::Ui, status: &Result<String, String>) {
    match status {
        Ok(msg) => {
            ui.label(RichText::new(msg));
        }
        Err(err) => {
            ui.colored_label(Color32::RED, err);
        }
    }
}
