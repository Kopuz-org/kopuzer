use std::pin::Pin;

use futures_util::stream;
use kopuzer_proto::v1::locker_service_server::LockerService;
use kopuzer_proto::v1::{
    DeleteTrackRequest, DeleteTrackResponse, GetTrackRequest, GetUsageRequest, ListTracksRequest,
    ListTracksResponse, LockerTrack, LockerUsage, StreamTrackRequest, TrackChunk,
    UploadTrackRequest, upload_track_request,
};
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::grpc::AppState;

#[derive(Clone)]
pub struct LockerGrpc {
    state: AppState,
}

impl LockerGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl LockerService for LockerGrpc {
    type StreamTrackStream = Pin<Box<dyn Stream<Item = Result<TrackChunk, Status>> + Send>>;

    #[tracing::instrument(skip(self, request))]
    async fn upload_track(
        &self,
        request: Request<Streaming<UploadTrackRequest>>,
    ) -> Result<Response<LockerTrack>, Status> {
        let auth = self.state.authenticate(&request)?;
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("first message must be UploadTrackMeta"))?;
        let meta = match first.payload {
            Some(upload_track_request::Payload::Meta(meta)) => meta,
            Some(upload_track_request::Payload::Chunk(_)) | None => {
                return Err(Status::invalid_argument(
                    "first message must be UploadTrackMeta",
                ));
            }
        };

        let chunks = stream::unfold(Some(stream), |state| async move {
            let mut stream = state?;
            match stream.message().await {
                Ok(Some(message)) => match message.payload {
                    Some(upload_track_request::Payload::Chunk(chunk)) => {
                        Some((Ok(chunk), Some(stream)))
                    }
                    Some(upload_track_request::Payload::Meta(_)) => Some((
                        Err(Status::invalid_argument(
                            "metadata may only appear in the first message",
                        )),
                        None,
                    )),
                    None => Some((Err(Status::invalid_argument("empty upload message")), None)),
                },
                Ok(None) => None,
                Err(status) => Some((Err(status), None)),
            }
        });

        let track = self
            .state
            .locker
            .upload_track(auth.user_id, meta, chunks)
            .await?;
        Ok(Response::new(track))
    }

    #[tracing::instrument(skip(self, request))]
    async fn list_tracks(
        &self,
        request: Request<ListTracksRequest>,
    ) -> Result<Response<ListTracksResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let response = self
            .state
            .locker
            .list_tracks(auth.user_id, req.limit, &req.page_token)
            .await?;
        Ok(Response::new(response))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_track(
        &self,
        request: Request<GetTrackRequest>,
    ) -> Result<Response<LockerTrack>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let track = self
            .state
            .locker
            .get_track(auth.user_id, &req.track_id)
            .await?;
        Ok(Response::new(track))
    }

    #[tracing::instrument(skip(self, request))]
    async fn delete_track(
        &self,
        request: Request<DeleteTrackRequest>,
    ) -> Result<Response<DeleteTrackResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        self.state
            .locker
            .delete_track(auth.user_id, &req.track_id)
            .await?;
        Ok(Response::new(DeleteTrackResponse {}))
    }

    #[tracing::instrument(skip(self, request))]
    async fn stream_track(
        &self,
        request: Request<StreamTrackRequest>,
    ) -> Result<Response<Self::StreamTrackStream>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let chunks = self.state.locker.stream_track(auth.user_id, req).await?;
        Ok(Response::new(chunks))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_usage(
        &self,
        request: Request<GetUsageRequest>,
    ) -> Result<Response<LockerUsage>, Status> {
        let auth = self.state.authenticate(&request)?;
        let usage = self.state.locker.get_usage(auth.user_id).await?;
        Ok(Response::new(usage))
    }
}
