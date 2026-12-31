package io.github.khopland.varde.spring;

import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.recurring.ScheduleInfo;
import io.github.khopland.varde.recurring.VardeScheduler;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Spring MVC REST controller for the recurring schedules, active when {@code varde-recurring} is on the classpath
 * and {@code varde.admin.enabled=true}.
 */
@RestController
@RequestMapping("${varde.admin.path:/varde/admin}")
public class VardeScheduleController {

    private final VardeScheduler scheduler;

    public VardeScheduleController(VardeScheduler scheduler) {
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    }

    @GetMapping("/schedules")
    public List<ScheduleInfo> schedules() {
        return scheduler.list();
    }

    @GetMapping("/schedules/{name}")
    public ResponseEntity<ScheduleInfo> schedule(@PathVariable String name) {
        return ResponseEntity.of(scheduler.find(name));
    }

    /** {@code false} if there is no such schedule, or if it is paused already. */
    @PostMapping("/schedules/{name}/pause")
    public Map<String, Boolean> pause(@PathVariable String name) {
        return Map.of("paused", scheduler.pause(name));
    }

    @PostMapping("/schedules/{name}/resume")
    public Map<String, Boolean> resume(@PathVariable String name) {
        return Map.of("resumed", scheduler.resume(name));
    }

    /** Pushes its task now as well, also while the schedule is paused. */
    @PostMapping("/schedules/{name}/run-now")
    public Map<String, Boolean> runNow(@PathVariable String name) {
        return Map.of("fired", scheduler.triggerNow(name));
    }
}
