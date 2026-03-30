use q_common::core::geo::{CameraROI, FlowRegion};
use q_common::core::rule::{AlertRules, DetectionPred, FlowPred, Predicate};
use rerun::RecordingStream;
use rerun::{
    components::{Color, Vector2D},
    Arrows2D, AsComponents, LineStrips2D, SerializedComponentBatch, Vec2D,
};
use std::collections::HashMap;
use uuid::Uuid;

/// A thin adapter so we can impl AsComponents
pub struct CameraRoiViz<'a> {
    pub roi: &'a CameraROI,
    pub frame_w: f32,
    pub frame_h: f32,
}

impl<'a> AsComponents for CameraRoiViz<'a> {
    fn as_serialized_batches(&self) -> Vec<SerializedComponentBatch> {
        let ring_px: Vec<[f32; 2]> = self
            .roi
            .normalized_points
            .iter()
            .map(|p| [p.x * self.frame_w, p.y * self.frame_h])
            .collect();

        let mut ring_px = ring_px;
        if let Some(first) = ring_px.first().cloned() {
            ring_px.push(first);
        }

        LineStrips2D::new([ring_px].into_iter())
            .with_colors([0x00FF00FF]) // green
            .with_labels([self.roi.label.clone().unwrap_or_default()])
            .as_serialized_batches()
    }
}

pub struct FlowRegionViz<'a> {
    pub fr: &'a FlowRegion,
    pub frame_w: f32,
    pub frame_h: f32,
}

impl<'a> AsComponents for FlowRegionViz<'a> {
    fn as_serialized_batches(&self) -> Vec<SerializedComponentBatch> {
        let mut ring: Vec<[f32; 2]> = self
            .fr
            .geometry
            .region
            .iter()
            .map(|p| [p.x * self.frame_w, p.y * self.frame_h])
            .collect();

        if let Some(first) = ring.first().cloned() {
            ring.push(first);
        }

        LineStrips2D::new([ring].into_iter())
            .with_colors([Color::from_rgb(0xFF, 0xFF, 0xFF)]) // white
            .as_serialized_batches()
    }
}

pub struct FlowEdgeViz<'a> {
    pub fr: &'a FlowRegion,
    pub frame_w: f32,
    pub frame_h: f32,
}

impl<'a> AsComponents for FlowEdgeViz<'a> {
    fn as_serialized_batches(&self) -> Vec<SerializedComponentBatch> {
        let (i, j) = self.fr.geometry.flow_edge;
        let pts = &self.fr.geometry.region;

        let edge_px = [
            [pts[i].x * self.frame_w, pts[i].y * self.frame_h],
            [pts[j].x * self.frame_w, pts[j].y * self.frame_h],
        ];

        LineStrips2D::new([edge_px].into_iter())
            .with_colors([Color::from_rgb(0xFF, 0x00, 0x00)]) // red
            .as_serialized_batches()
    }
}

/// yellow arrow: origin = mid-edge, dir = outward (+90° CW)
pub struct FlowArrow<'a> {
    pub fr: &'a FlowRegion,
    pub frame_w: f32,
    pub frame_h: f32,
    pub scale: f32,
}
impl<'a> AsComponents for FlowArrow<'a> {
    fn as_serialized_batches(&self) -> Vec<SerializedComponentBatch> {
        let (i, j) = self.fr.geometry.flow_edge;
        let pts = &self.fr.geometry.region;

        let p0 = [pts[i].x * self.frame_w, pts[i].y * self.frame_h];
        let p1 = [pts[j].x * self.frame_w, pts[j].y * self.frame_h];

        // midpoint
        let origin = [0.5 * (p0[0] + p1[0]), 0.5 * (p0[1] + p1[1])];

        // edge-vector (Q space, pixel units)
        let edge = [p1[0] - p0[0], p1[1] - p0[1]];
        // +90° CW rotation -> outward when vertices are CW
        let outward = [edge[1] * self.scale, -edge[0] * self.scale];

        Arrows2D::from_vectors(vec![Vector2D(Vec2D(outward))])
            .with_origins(vec![origin])
            .with_colors([Color::from_rgb(0xFF, 0xFF, 0x00)]) // yellow
            .as_serialized_batches()
    }
}

pub fn emit_rule_overlay(rec: &RecordingStream, rules: &AlertRules, frame_w: f32, frame_h: f32) {
    rec.set_time_sequence("timeless", 0);

    for rule in &rules.alert_rules {
        for scope in &rule.sensor_scopes {
            let sensor_id = &scope.sensor_id;

            // 2) Build roi_map: Uuid → &CameraROI
            let roi_map: HashMap<Uuid, &CameraROI> = scope
                .camera_rois
                .iter()
                .map(|roi| (roi.roi_id, roi))
                .collect();

            let flow_map: HashMap<Uuid, &FlowRegion> = scope
                .flow_regions
                .iter()
                .map(|fr| (fr.region_id, fr))
                .collect();

            // 3) Draw only the ROIs actually referenced by any DetectionPred
            for clause in &rule.clauses {
                for pred in &clause.predicates {
                    if let Predicate::Detection(DetectionPred {
                        roi_ids: Some(ids), ..
                    }) = pred
                    {
                        for roi_id in ids {
                            if let Some(roi) = roi_map.get(roi_id) {
                                let path = format!("stream/{sensor_id}/roi/{roi_id}");
                                rec.log_static(
                                    path,
                                    &CameraRoiViz {
                                        roi: roi,
                                        frame_w,
                                        frame_h,
                                    },
                                )
                                .expect("logging ROI");
                            }
                        }
                    }
                    if let Predicate::Flow(FlowPred { region_id, .. }) = pred {
                        let Some(fr) = flow_map.get(region_id) else {
                            continue;
                        };
                        let base = format!("stream/{}/flow/{}", scope.sensor_id, region_id);

                        rec.log_static(
                            format!("{base}/region"),
                            &FlowRegionViz {
                                fr,
                                frame_w: frame_w,
                                frame_h: frame_h,
                            },
                        )
                        .unwrap();

                        rec.log_static(
                            format!("{base}/edge"),
                            &FlowEdgeViz {
                                fr,
                                frame_w: frame_w,
                                frame_h: frame_h,
                            },
                        )
                        .unwrap();

                        rec.log_static(
                            format!("{base}/arrow"),
                            &FlowArrow {
                                fr,
                                frame_w: frame_w,
                                frame_h: frame_h,
                                scale: 0.25,
                            },
                        )
                        .unwrap();
                    }
                }
            }
        }
    }

    rec.flush_blocking();
}
