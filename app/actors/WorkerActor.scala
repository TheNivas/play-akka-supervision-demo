package actors

import org.apache.pekko.actor.typed.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors

object WorkerActor:

  enum Command:
    case Calculate(a: Int, b: Int, replyTo: ActorRef[Response])
    case Crash

  enum Response:
    case Calculated(result: Int)
    case Failed(reason: String)

  def apply(): Behavior[Command] =
    Behaviors.setup { context =>
      context.log.info("Worker actor started")

      Behaviors.receiveMessage[Command] {

          case Command.Calculate(_, 0, replyTo) =>
            replyTo ! Response.Failed("Division by zero")
            Behaviors.same

          case Command.Calculate(a, b, replyTo) =>
            context.log.info(s"Processing $a / $b")
            replyTo ! Response.Calculated(a / b)
            Behaviors.same

          case Command.Crash =>
            throw new ArithmeticException("Simulated worker failure")
        }
        .receiveSignal {

          case (_, PreRestart) =>
            context.log.warn("Worker restarting")
            Behaviors.same

          case (_, PostStop) =>
            context.log.info("Worker stopped")
            Behaviors.same
        }
    }