use {
	crate::Component,
	futures::{StreamExt as _, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_client::{prelude::*, sync::Message},
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_server_core::{
		Session,
		sync::{Direction, InnerArg, Roots},
	},
	tokio::sync::mpsc,
	tokio_stream::wrappers::ReceiverStream,
};

mod get;
mod put;

type Input = BoxStream<'static, tg::Result<Message>>;
type Sender = mpsc::Sender<tg::Result<Message>>;
type Key = (tg::object::Id, tg::authorization::Subject);
type Order = (tg::sync::Priority, Option<tg::sync::PushKind>);

impl Component {
	pub(super) async fn sync_roots(&self, session: &Session, roots: Roots) -> tg::Result<()> {
		let Roots {
			direction,
			location,
			submissions,
		} = roots;
		let (sender, receiver) =
			mpsc::channel(session.server.config.sync.push_channel_capacity.max(1));
		let sync = match &direction {
			Direction::Push(id) => Some(tg::sync::Join::Runner(id.clone())),
			Direction::Pull => None,
		};
		let arg = tg::sync::Arg {
			eager: false,
			location: Some(location.clone().into()),
			peer: Some(tg::Location::Local(tg::location::Local::default())),
			sync,
			..Default::default()
		};
		let inner = InnerArg {
			arg,
			process: matches!(direction, Direction::Push(_)),
			trust: false,
		};
		let stream = ReceiverStream::new(receiver).boxed();
		let (header, input) = match self.sync_inner(session, inner, stream).await? {
			ControlFlow::Break(result) => result,
			ControlFlow::Continue(error) => return Err(error),
		};
		match direction {
			Direction::Push(runner) => {
				if header.sync.as_ref().map(|s| &s.node)
					!= Some(&tg::sync::Id::with_runner(&runner))
				{
					return Err(tg::error!("unexpected runner sync id"));
				}
				put::run(session, location, submissions, input, sender).await
			},
			Direction::Pull => {
				self.get_roots(
					session,
					None,
					Some(submissions),
					Some(location),
					input,
					sender,
				)
				.await
			},
		}
	}

	pub(super) fn sync_runner(
		&self,
		session: &Session,
		runner: tg::runner::Id,
		arg: &tg::sync::Arg,
		stream: Input,
	) -> tg::Result<(tg::sync::Header, Input)> {
		if !session.context.principal.is_root()
			&& session.context.principal != tg::Principal::Runner(runner.clone())
		{
			return Err(tg::error!(unauthorized, "unauthorized runner"));
		}
		if arg.eager || !arg.get.is_empty() || !arg.put.is_empty() || !arg.roots.is_empty() {
			return Err(tg::error!("expected an empty runner sync"));
		}
		let id = tg::sync::Id::with_runner(&runner);
		let header = tg::sync::Header {
			sync: Some(tg::Referent::with_node(id)),
			tokens: std::collections::BTreeMap::default(),
		};
		let (sender, receiver) = mpsc::channel(session.server.config.sync.channel_capacity.max(1));
		let session = session.clone();
		let component = self.clone();
		let task = Task::spawn(move |_| async move {
			if let Err(error) = component
				.get_roots(&session, Some(runner), None, None, stream, sender.clone())
				.await
			{
				sender.send(Err(error)).await.ok();
			}
		});
		Ok((header, ReceiverStream::new(receiver).attach(task).boxed()))
	}
}
