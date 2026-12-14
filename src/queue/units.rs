//! Systemd unit file generation for the queue scheduler and job runner.

/// Render the `nosyjackdaw-queue.service` systemd unit file.
pub fn queue_service(exe: &str, jobs_dir: &str, state_dir: &str, data_dir: &str) -> String {
    format!(
        "[Unit]\n\
         Description=NosyJackdaw job queue scheduler\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={exe} queue run --jobs-dir {jobs_dir} --state-dir {state_dir} --data-dir {data_dir}\n\
         Restart=on-failure\n\
         MemoryMax=5G\n\
         CPUQuota=300%\n\
         Nice=10\n\
         IOSchedulingClass=idle\n\
         CPUSchedulingPolicy=batch\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n"
    )
}

/// Render the `nosyjackdaw-job@.service` systemd template unit file.
pub fn job_service(exe: &str, jobs_dir: &str, data_dir: &str) -> String {
    format!(
        "[Unit]\n\
         Description=NosyJackdaw job runner (%i)\n\
         \n\
         [Service]\n\
         Type=oneshot\n\
         ExecStart={exe} job run --data-dir {data_dir} {jobs_dir}/%i.toml\n\
         MemoryMax=5G\n\
         CPUQuota=300%\n\
         Nice=10\n\
         IOSchedulingClass=idle\n\
         CPUSchedulingPolicy=batch\n"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units_contain_limits_paths_and_no_crlf() {
        let q = queue_service(
            "/usr/local/bin/nosyjackdaw",
            "/var/lib/nj/jobs",
            "/var/lib/nj/state",
            "/var/lib/nj/data",
        );
        assert!(!q.contains('\r'));
        assert!(q.contains("Type=simple"));
        assert!(q.contains(
            "ExecStart=/usr/local/bin/nosyjackdaw queue run --jobs-dir /var/lib/nj/jobs --state-dir /var/lib/nj/state --data-dir /var/lib/nj/data"
        ));
        assert!(q.contains("Restart=on-failure"));
        assert!(q.contains("MemoryMax=5G"));
        assert!(q.contains("CPUQuota=300%"));
        assert!(q.contains("Nice=10"));
        assert!(q.contains("IOSchedulingClass=idle"));
        assert!(q.contains("CPUSchedulingPolicy=batch"));
        assert!(q.contains("WantedBy=default.target"));

        let j = job_service(
            "/usr/local/bin/nosyjackdaw",
            "/var/lib/nj/jobs",
            "/var/lib/nj/data",
        );
        assert!(!j.contains('\r'));
        assert!(j.contains("Type=oneshot"));
        assert!(j.contains(
            "ExecStart=/usr/local/bin/nosyjackdaw job run --data-dir /var/lib/nj/data /var/lib/nj/jobs/%i.toml"
        ));
        assert!(j.contains("MemoryMax=5G"));
        assert!(j.contains("CPUQuota=300%"));
        assert!(j.contains("Nice=10"));
        assert!(j.contains("IOSchedulingClass=idle"));
        assert!(j.contains("CPUSchedulingPolicy=batch"));
    }
}
