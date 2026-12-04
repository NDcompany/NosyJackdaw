//! Desktop GUI built with eframe and egui.

use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use eframe::egui::{
    self, Color32, RichText, ScrollArea, TextEdit, ThemePreference, ViewportBuilder,
};

use super::{
    build_report, format_cell, list_report_specs, load_rows, open_folder, pause, report_dir,
    resume, run_query, start, stop, tail, AppPaths, DatasetBinding, JobRow, QueryResult,
};

const ICON_PNG: &[u8] = include_bytes!("../../assets/logo/logo-256.png");
const REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const LOG_LINES: usize = 200;
const STAGES: &[&str] = &["frame", "dns", "tls", "crawl"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Jobs,
    Log,
    Query,
    Report,
    Settings,
}

/// Launch the NosyJackdaw desktop window.
pub fn run() -> Result<(), String> {
    let mut viewport = ViewportBuilder::default()
        .with_title("NosyJackdaw")
        .with_app_id("nosyjackdaw")
        .with_inner_size([1100.0, 720.0]);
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
        Box::new(|cc| {
            cc.egui_ctx.set_theme(ThemePreference::System);
            Ok(Box::new(NosyJackdawApp::new()))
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
    tab: Tab,
    jobs: Vec<JobRow>,
    jobs_last_refresh: Option<Instant>,
    jobs_status: Option<Result<String, String>>,
    log_job: String,
    log_text: String,
    log_error: Option<String>,
    log_last_refresh: Option<Instant>,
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
    fn new() -> Self {
        let paths = AppPaths::load_default();
        let settings_draft = paths.clone();
        let mut app = Self {
            paths,
            settings_draft,
            settings_status: None,
            tab: Tab::Jobs,
            jobs: Vec::new(),
            jobs_last_refresh: None,
            jobs_status: None,
            log_job: String::new(),
            log_text: String::new(),
            log_error: None,
            log_last_refresh: None,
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
        if self.log_job.is_empty() {
            if let Some(first) = self.jobs.first() {
                self.log_job = first.id.clone();
            }
        }
        if self.report_job.is_empty() {
            if let Some(first) = self.jobs.first() {
                self.report_job = first.id.clone();
            }
        }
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
        if let Some(rx) = &self.query_rx {
            match rx.try_recv() {
                Ok(res) => {
                    self.query_result = Some(res);
                    self.query_rx = None;
                }
                Err(TryRecvError::Empty) => {
                    ctx.request_repaint_after(Duration::from_millis(100));
                }
                Err(TryRecvError::Disconnected) => {
                    self.query_result = Some(Err("query worker stopped unexpectedly".to_string()));
                    self.query_rx = None;
                }
            }
        }

        if let Some(rx) = &self.report_rx {
            match rx.try_recv() {
                Ok(res) => {
                    self.report_result = Some(res);
                    self.report_rx = None;
                }
                Err(TryRecvError::Empty) => {
                    ctx.request_repaint_after(Duration::from_millis(100));
                }
                Err(TryRecvError::Disconnected) => {
                    self.report_result =
                        Some(Err("report worker stopped unexpectedly".to_string()));
                    self.report_rx = None;
                }
            }
        }
    }

    fn render_tabs(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            let tabs = [
                (Tab::Jobs, "Jobs"),
                (Tab::Log, "Log"),
                (Tab::Query, "Query"),
                (Tab::Report, "Report"),
                (Tab::Settings, "Settings"),
            ];
            for (tab, label) in tabs {
                if ui.selectable_label(self.tab == tab, label).clicked() {
                    self.tab = tab;
                    match tab {
                        Tab::Jobs => self.refresh_jobs(),
                        Tab::Log => self.refresh_log(),
                        Tab::Report => self.refresh_specs(),
                        Tab::Query | Tab::Settings => {}
                    }
                }
            }
        });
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
        let paths = self.paths.clone();
        let rows = self.jobs.clone();

        ScrollArea::both().show(ui, |ui| {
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
                        ui.monospace(&row.id);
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
                                    ui.colored_label(Color32::from_rgb(30, 120, 210), "running");
                                }
                            }
                        });

                        let last_text = match row.last_ok {
                            Some(true) => "ok",
                            Some(false) => "failed",
                            None => "-",
                        };
                        let last_resp = ui.label(last_text);
                        if let Some(ts) = row.last_finished {
                            last_resp.on_hover_text(format!("Finished at unix {ts}"));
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
                egui::ComboBox::from_id_salt(("query_stage", idx))
                    .selected_text(&ds.stage)
                    .show_ui(ui, |ui| {
                        for &stage in STAGES {
                            ui.selectable_value(&mut ds.stage, stage.to_string(), stage);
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
            if let Some(status) = &self.settings_status {
                show_status_message(ui, status);
            }
        });
    }
}

impl eframe::App for NosyJackdawApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_workers(ctx);

        egui::TopBottomPanel::top("top_tabs").show(ctx, |ui| {
            self.render_tabs(ui);
        });

        egui::CentralPanel::default().show(ctx, |ui| match self.tab {
            Tab::Jobs => self.render_jobs_tab(ui, ctx),
            Tab::Log => self.render_log_tab(ui, ctx),
            Tab::Query => self.render_query_tab(ui, ctx),
            Tab::Report => self.render_report_tab(ui, ctx),
            Tab::Settings => self.render_settings_tab(ui),
        });
    }
}

fn folder_row(ui: &mut egui::Ui, label: &str, path: &mut PathBuf) {
    ui.label(label);
    let mut text = path.to_string_lossy().into_owned();
    let changed = ui
        .add(TextEdit::singleline(&mut text).desired_width(420.0))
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
