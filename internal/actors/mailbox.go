package actors

type Mail struct { // Метаданные для сообщений
	From    AID // AID отправителя
	To      AID // AID получателя
	Message any
}

type Mailbox struct {
	Mails chan Mail
}
