use kopuzer_proto::v1::family_service_server::FamilyService as FamilyServiceTrait;
use kopuzer_proto::v1::{
    CreateFamilyRequest, CreateInviteRequest, DeleteFamilyRequest, DeleteFamilyResponse, Family,
    FamilyInvite, FamilyMember, GetFamilyRequest, GetParentalControlsRequest, JoinFamilyRequest,
    LeaveFamilyRequest, LeaveFamilyResponse, ListFamilyTracksRequest, ListFamilyTracksResponse,
    ParentalControls, RemoveMemberRequest, RemoveMemberResponse, SetParentalControlsRequest,
    StreamFamilyTrackRequest, UpdateFamilyRequest, UpdateMemberRequest,
};
use tonic::{Request, Response, Status};

use crate::grpc::AppState;
use crate::locker::TrackChunkStream;

#[derive(Clone)]
pub struct FamilyGrpc {
    state: AppState,
}

impl FamilyGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl FamilyServiceTrait for FamilyGrpc {
    type StreamFamilyTrackStream = TrackChunkStream;

    #[tracing::instrument(skip(self, request))]
    async fn create_family(
        &self,
        request: Request<CreateFamilyRequest>,
    ) -> Result<Response<Family>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let family = self
            .state
            .family
            .create_family(auth.user_id, &req.name)
            .await?;
        Ok(Response::new(family))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_family(
        &self,
        request: Request<GetFamilyRequest>,
    ) -> Result<Response<Family>, Status> {
        let auth = self.state.authenticate(&request)?;
        let family = self.state.family.get_family(auth.user_id).await?;
        Ok(Response::new(family))
    }

    #[tracing::instrument(skip(self, request))]
    async fn update_family(
        &self,
        request: Request<UpdateFamilyRequest>,
    ) -> Result<Response<Family>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let family = self
            .state
            .family
            .update_family(auth.user_id, &req.name)
            .await?;
        Ok(Response::new(family))
    }

    #[tracing::instrument(skip(self, request))]
    async fn delete_family(
        &self,
        request: Request<DeleteFamilyRequest>,
    ) -> Result<Response<DeleteFamilyResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        self.state.family.delete_family(auth.user_id).await?;
        Ok(Response::new(DeleteFamilyResponse {}))
    }

    #[tracing::instrument(skip(self, request))]
    async fn create_invite(
        &self,
        request: Request<CreateInviteRequest>,
    ) -> Result<Response<FamilyInvite>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let invite = self
            .state
            .family
            .create_invite(auth.user_id, req.role)
            .await?;
        Ok(Response::new(invite))
    }

    #[tracing::instrument(skip(self, request))]
    async fn join_family(
        &self,
        request: Request<JoinFamilyRequest>,
    ) -> Result<Response<Family>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let family = self
            .state
            .family
            .join_family(auth.user_id, &req.code, &req.profile_name)
            .await?;
        Ok(Response::new(family))
    }

    #[tracing::instrument(skip(self, request))]
    async fn leave_family(
        &self,
        request: Request<LeaveFamilyRequest>,
    ) -> Result<Response<LeaveFamilyResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        self.state.family.leave_family(auth.user_id).await?;
        Ok(Response::new(LeaveFamilyResponse {}))
    }

    #[tracing::instrument(skip(self, request))]
    async fn remove_member(
        &self,
        request: Request<RemoveMemberRequest>,
    ) -> Result<Response<RemoveMemberResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        self.state
            .family
            .remove_member(auth.user_id, &req.user_id)
            .await?;
        Ok(Response::new(RemoveMemberResponse {}))
    }

    #[tracing::instrument(skip(self, request))]
    async fn update_member(
        &self,
        request: Request<UpdateMemberRequest>,
    ) -> Result<Response<FamilyMember>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let member = self.state.family.update_member(auth.user_id, req).await?;
        Ok(Response::new(member))
    }

    #[tracing::instrument(skip(self, request))]
    async fn set_parental_controls(
        &self,
        request: Request<SetParentalControlsRequest>,
    ) -> Result<Response<ParentalControls>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let controls = self
            .state
            .family
            .set_parental_controls(auth.user_id, req)
            .await?;
        Ok(Response::new(controls))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_parental_controls(
        &self,
        request: Request<GetParentalControlsRequest>,
    ) -> Result<Response<ParentalControls>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let controls = self
            .state
            .family
            .get_parental_controls(auth.user_id, &req.user_id)
            .await?;
        Ok(Response::new(controls))
    }

    #[tracing::instrument(skip(self, request))]
    async fn list_family_tracks(
        &self,
        request: Request<ListFamilyTracksRequest>,
    ) -> Result<Response<ListFamilyTracksResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let response = self
            .state
            .family
            .list_family_tracks(auth.user_id, req.limit, &req.page_token)
            .await?;
        Ok(Response::new(response))
    }

    #[tracing::instrument(skip(self, request))]
    async fn stream_family_track(
        &self,
        request: Request<StreamFamilyTrackRequest>,
    ) -> Result<Response<Self::StreamFamilyTrackStream>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let chunks = self
            .state
            .family
            .stream_family_track(auth.user_id, req)
            .await?;
        Ok(Response::new(chunks))
    }
}
