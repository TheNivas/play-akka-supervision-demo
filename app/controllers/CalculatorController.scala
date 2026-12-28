package controllers

import javax.inject.{Inject, Singleton}

import org.apache.pekko.actor.typed.{ActorRef, Scheduler}
import org.apache.pekko.actor.typed.scaladsl.AskPattern.*

import org.apache.pekko.pattern.AskTimeoutException
import org.apache.pekko.util.Timeout

import play.api.mvc.*
import play.api.libs.json.Json

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

import actors.WorkerActor.{Command, Response}


@Singleton
class CalculatorController @Inject()(cc: ControllerComponents,
                                      supervisor: ActorRef[Command],
                                      scheduler: Scheduler)
                                      (using ec: ExecutionContext)
                                      extends AbstractController(cc):

  private given Timeout = Timeout(3.seconds)
  private given Scheduler = scheduler


  def calculate(a: Int, b: Int): Action[AnyContent] =
    Action.async {

      supervisor.ask[Response] { replyTo =>
          Command.Calculate(a, b, replyTo)
        }.map {

          case Response.Calculated(result) =>
            Ok(Json.obj("result" -> result))

          case Response.Failed(reason) =>
            BadRequest(Json.obj("error" -> reason))
        }
        .recover {
          case _: AskTimeoutException =>
            GatewayTimeout(
              Json.obj("error" -> "Actor response timed out")
            )
        }
    }

  def crash(): Action[AnyContent] =
    Action {
      supervisor ! Command.Crash
      Accepted(Json.obj("message" -> "Crash command submitted"))
    }