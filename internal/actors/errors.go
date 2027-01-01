package actors

import "errors"

var (
	INVALID_REQUESTCTX       = errors.New("Неверный RequestCtx")
	MAILBOX_IS_FULL          = errors.New("Mailbox полный")
	MAIL_NOT_SENDED          = errors.New("Не удалось записать Mail в MailBox")
	AID_ALREADY_TAKEN        = errors.New("Актор с таким AID уже есть")
	AID_NOT_FOUND            = errors.New("AID не найден")
	ACTOR_SYSTEM_SHUTDOWNING = errors.New("Actor System завершается")
	NO_AVAILABLE_ACTORS      = errors.New("Нет доступных акторов")
	GROUP_NOT_FOUND          = errors.New("KindGroup не найдена")
	GROUP_ALREADY_EXISTS     = errors.New("KindGroup с таким Kind уже существует")
	PARENT_NOT_FOUND         = errors.New("Родительский актор не найден")
	PARENT_STOPPING          = errors.New("Родительский актор останавливается")
	ALREADY_RESPONDED        = errors.New("Ответ на Request уже был отправлен")
)
