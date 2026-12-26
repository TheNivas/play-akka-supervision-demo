package actors

import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors

import scala.concurrent.duration.*

object SupervisorActor:

  def apply(): Behavior[WorkerActor.Command] =
    Behaviors.setup { context =>

      val supervisedBehavior =
        Behaviors
          .supervise(WorkerActor())
          .onFailure[ArithmeticException](
            SupervisorStrategy.restart
              .withLimit(3, 1.minute)
          )

      val worker: ActorRef[WorkerActor.Command] =
        context.spawn(
          supervisedBehavior,
          "worker"
        )

      context.log.info("Supervisor actor started")

      Behaviors.receiveMessage { command =>

        worker ! command

        Behaviors.same
      }
    }